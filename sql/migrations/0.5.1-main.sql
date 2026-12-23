-- Migration from 0.5.1 to main
-- Fence worker writes by claim token and bound cleanup by task creation time.
-- Existing claims keep a NULL token and finish using the legacy signatures.

do $$
declare
  v_queue text;
begin
  for v_queue in select queue_name from absurd.queues order by queue_name
  loop
    execute format(
      'alter table absurd.%I add column if not exists claim_token uuid',
      'r_' || v_queue
    );
  end loop;
end;
$$;

create or replace function absurd.get_schema_version ()
  returns text
  language sql
as $$
  select 'main'::text;
$$;

create or replace function absurd.ensure_queue_tables (p_queue_name text)
  returns void
  language plpgsql
as $$
declare
  v_storage_mode text := 'unpartitioned';
  v_t_suffix text;
  v_r_suffix text;
  v_c_suffix text;
  v_w_suffix text;
  v_t_idempotency_def text;
begin
  perform absurd.validate_queue_name(p_queue_name);

  select storage_mode into v_storage_mode
  from absurd.queues
  where queue_name = p_queue_name;

  v_storage_mode := coalesce(v_storage_mode, 'unpartitioned');

  if v_storage_mode not in ('unpartitioned', 'partitioned') then
    raise exception 'Unsupported queue storage mode "%"', v_storage_mode;
  end if;

  if v_storage_mode = 'partitioned' then
    v_t_suffix := 'partition by range (task_id)';
    v_r_suffix := 'partition by range (run_id)';
    v_c_suffix := 'partition by range (task_id)';
    v_w_suffix := 'partition by range (run_id)';
    v_t_idempotency_def := 'idempotency_key text';
  else
    v_t_suffix := 'with (fillfactor=70)';
    v_r_suffix := 'with (fillfactor=70)';
    v_c_suffix := 'with (fillfactor=70)';
    v_w_suffix := '';
    v_t_idempotency_def := 'idempotency_key text unique';
  end if;

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid primary key,
        task_name text not null,
        params jsonb not null,
        headers jsonb,
        retry_strategy jsonb,
        max_attempts integer,
        cancellation jsonb,
        enqueue_at timestamptz not null default absurd.current_time(),
        first_started_at timestamptz,
        state text not null check (state in (''pending'', ''running'', ''sleeping'', ''completed'', ''failed'', ''cancelled'')),
        attempts integer not null default 0,
        last_attempt_run uuid,
        completed_payload jsonb,
        cancelled_at timestamptz,
        %s
     ) %s',
    't_' || p_queue_name,
    v_t_idempotency_def,
    v_t_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        run_id uuid primary key,
        task_id uuid not null,
        attempt integer not null,
        state text not null check (state in (''pending'', ''running'', ''sleeping'', ''completed'', ''failed'', ''cancelled'')),
        claimed_by text,
        claim_expires_at timestamptz,
        available_at timestamptz not null,
        wake_event text,
        event_payload jsonb,
        started_at timestamptz,
        completed_at timestamptz,
        failed_at timestamptz,
        result jsonb,
        failure_reason jsonb,
        created_at timestamptz not null default absurd.current_time(),
        claim_token uuid
     ) %s',
    'r_' || p_queue_name,
    v_r_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid not null,
        checkpoint_name text not null,
        state jsonb,
        status text not null default ''committed'',
        owner_run_id uuid,
        updated_at timestamptz not null default absurd.current_time(),
        primary key (task_id, checkpoint_name)
     ) %s',
    'c_' || p_queue_name,
    v_c_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        event_name text primary key,
        payload jsonb,
        emitted_at timestamptz not null default absurd.current_time()
     )',
    'e_' || p_queue_name
  );

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid not null,
        run_id uuid not null,
        step_name text not null,
        event_name text not null,
        timeout_at timestamptz,
        created_at timestamptz not null default absurd.current_time(),
        primary key (run_id, step_name)
     ) %s',
    'w_' || p_queue_name,
    v_w_suffix
  );

  if v_storage_mode = 'partitioned' then
    execute format(
      'create table if not exists absurd.%I (
          idempotency_key text primary key,
          task_id uuid not null
       )',
      'i_' || p_queue_name
    );
  end if;

  execute format(
    'create index if not exists %I on absurd.%I (state, available_at)',
    ('r_' || p_queue_name) || '_sai',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)',
    ('r_' || p_queue_name) || '_ti',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (claim_expires_at)
      where state = ''running''
        and claim_expires_at is not null',
    ('r_' || p_queue_name) || '_cei',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)
      where cancellation is not null',
    ('t_' || p_queue_name) || '_ci',
    't_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (event_name)',
    ('w_' || p_queue_name) || '_eni',
    'w_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)',
    ('w_' || p_queue_name) || '_ti',
    'w_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (emitted_at)',
    ('e_' || p_queue_name) || '_eai',
    'e_' || p_queue_name
  );

  if v_storage_mode = 'partitioned' then
    execute format(
      'create index if not exists %I on absurd.%I (task_id)',
      ('i_' || p_queue_name) || '_ti',
      'i_' || p_queue_name
    );

    perform absurd.ensure_partitions(p_queue_name);
  end if;
end;
$$;

create or replace function absurd._claim_task (
  p_queue_name text,
  p_worker_id text,
  p_claim_timeout integer,
  p_qty integer,
  p_fenced boolean
)
  returns table (
    run_id uuid,
    task_id uuid,
    attempt integer,
    task_name text,
    params jsonb,
    retry_strategy jsonb,
    max_attempts integer,
    headers jsonb,
    wake_event text,
    event_payload jsonb,
    claim_token uuid
  )
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_claim_timeout integer := greatest(coalesce(p_claim_timeout, 30), 0);
  v_worker_id text := coalesce(nullif(p_worker_id, ''), 'worker');
  v_qty integer := greatest(coalesce(p_qty, 1), 1);
  v_claim_until timestamptz := null;
  v_sql text;
  v_expired_run record;
  v_cancel_candidate record;
  v_expired_sweep_limit integer;
begin
  if v_claim_timeout > 0 then
    v_claim_until := v_now + make_interval(secs => v_claim_timeout);
  end if;

  -- Keep claim polling work bounded: process at most v_qty expired leases
  -- per claim call.
  v_expired_sweep_limit := greatest(v_qty, 1);

  -- Apply cancellation rules before claiming.
  --
  -- Use cancel_task() so lock order stays consistent (runs first, task second)
  -- with complete_run()/fail_run().
  for v_cancel_candidate in
    execute format(
      'select task_id
         from absurd.%I
        where state in (''pending'', ''sleeping'', ''running'')
          and cancellation is not null
          and (
            (
              (cancellation->>''max_delay'')::bigint is not null
              and first_started_at is null
              and extract(epoch from ($1 - enqueue_at)) >= (cancellation->>''max_delay'')::bigint
            )
            or
            (
              (cancellation->>''max_duration'')::bigint is not null
              and first_started_at is not null
              and extract(epoch from ($1 - first_started_at)) >= (cancellation->>''max_duration'')::bigint
            )
          )
        order by task_id',
      't_' || p_queue_name
    )
  using v_now
  loop
    perform absurd.cancel_task(p_queue_name, v_cancel_candidate.task_id);
  end loop;

  for v_expired_run in
    execute format(
      'select run_id,
              claimed_by,
              claim_token,
              claim_expires_at,
              attempt
         from absurd.%I
        where state = ''running''
          and claim_expires_at is not null
          and claim_expires_at <= $1
        order by claim_expires_at, run_id
        limit $2
        for update skip locked',
      'r_' || p_queue_name
    )
  using v_now, v_expired_sweep_limit
  loop
    perform absurd.fail_run(
      p_queue_name,
      v_expired_run.run_id,
      jsonb_strip_nulls(jsonb_build_object(
        'name', '$ClaimTimeout',
        'message', 'worker did not finish task within claim interval',
        'workerId', v_expired_run.claimed_by,
        'claimExpiredAt', v_expired_run.claim_expires_at,
        'attempt', v_expired_run.attempt
      )),
      null,
      v_expired_run.claim_token
    );
  end loop;

  v_sql := format(
    'with candidate as (
        select r.run_id
          from absurd.%1$I r
          join absurd.%2$I t on t.task_id = r.task_id
         where r.state in (''pending'', ''sleeping'')
           and t.state in (''pending'', ''sleeping'', ''running'')
           and r.available_at <= $1
         order by r.available_at, r.run_id
         limit $2
         for update skip locked
     ),
     updated as (
        update absurd.%1$I r
           set state = ''running'',
               claimed_by = $3,
               claim_token = case when $5 then gen_random_uuid() end,
               claim_expires_at = $4,
               started_at = $1,
               available_at = $1
         where run_id in (select run_id from candidate)
         returning r.run_id, r.task_id, r.attempt, r.claim_token
     ),
     task_upd as (
        update absurd.%2$I t
           set state = ''running'',
               attempts = greatest(t.attempts, u.attempt),
               first_started_at = coalesce(t.first_started_at, $1),
               last_attempt_run = u.run_id
          from updated u
         where t.task_id = u.task_id
         returning t.task_id
     ),
     wait_cleanup as (
        delete from absurd.%3$I w
         using updated u
        where w.run_id = u.run_id
          and w.timeout_at is not null
          and w.timeout_at <= $1
        returning w.run_id
     )
     select
       u.run_id,
       u.task_id,
       u.attempt,
       t.task_name,
       t.params,
       t.retry_strategy,
       t.max_attempts,
       t.headers,
       r.wake_event,
       r.event_payload,
       u.claim_token
     from updated u
     join absurd.%1$I r on r.run_id = u.run_id
     join absurd.%2$I t on t.task_id = u.task_id
     order by r.available_at, u.run_id',
    'r_' || p_queue_name,
    't_' || p_queue_name,
    'w_' || p_queue_name
  );

  return query execute v_sql using v_now, v_qty, v_worker_id, v_claim_until, p_fenced;
end;
$$;

create or replace function absurd.claim_task (
  p_queue_name text,
  p_worker_id text,
  p_claim_timeout integer default 30,
  p_qty integer default 1
)
  returns table (
    run_id uuid,
    task_id uuid,
    attempt integer,
    task_name text,
    params jsonb,
    retry_strategy jsonb,
    max_attempts integer,
    headers jsonb,
    wake_event text,
    event_payload jsonb
  )
  language sql
as $$
  select run_id, task_id, attempt, task_name, params, retry_strategy,
         max_attempts, headers, wake_event, event_payload
    from absurd._claim_task($1, $2, $3, $4, false);
$$;

create or replace function absurd.claim_task_with_token (
  p_queue_name text,
  p_worker_id text,
  p_claim_timeout integer default 30,
  p_qty integer default 1
)
  returns table (
    run_id uuid,
    task_id uuid,
    attempt integer,
    task_name text,
    params jsonb,
    retry_strategy jsonb,
    max_attempts integer,
    headers jsonb,
    wake_event text,
    event_payload jsonb,
    claim_token uuid
  )
  language sql
as $$
  select * from absurd._claim_task($1, $2, $3, $4, true);
$$;

create or replace function absurd._check_claim (p_actual uuid, p_expected uuid)
  returns void
  language plpgsql
as $$
begin
  if p_actual is distinct from p_expected then
    raise exception sqlstate 'AB004' using message = 'The worker claim has been lost';
  end if;
end;
$$;

create or replace function absurd.complete_run (
  p_queue_name text,
  p_run_id uuid,
  p_state jsonb,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
  v_state text;
  v_now timestamptz := absurd.current_time();
begin
  execute format(
    'select task_id, state, claim_token
       from absurd.%I
      where run_id = $1
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_state, v_claim_token
  using p_run_id;

  if v_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;
  if v_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" not found in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_state <> 'running' then
    raise exception 'Run "%" is not currently running in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'update absurd.%I
        set state = ''completed'',
            claim_token = null,
            completed_at = $2,
            result = $3
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, v_now, p_state;

  execute format(
    'update absurd.%I
        set state = ''completed'',
            completed_payload = $2,
            last_attempt_run = $3
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id, p_state, p_run_id;

  execute format(
    'delete from absurd.%I where run_id = $1',
    'w_' || p_queue_name
  ) using p_run_id;
end;
$$;

create or replace function absurd.complete_run (
  p_queue_name text,
  p_run_id uuid,
  p_state jsonb default null
)
  returns void
  language sql
as $$
  select absurd.complete_run($1, $2, $3, null::uuid);
$$;

create or replace function absurd.schedule_run (
  p_queue_name text,
  p_run_id uuid,
  p_wake_at timestamptz,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
begin
  execute format(
    'select task_id, claim_token
       from absurd.%I
      where run_id = $1
        and state = ''running''
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_claim_token
  using p_run_id;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" is not currently running in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'update absurd.%I
        set state = ''sleeping'',
            claimed_by = null,
            claim_token = null,
            claim_expires_at = null,
            available_at = $2,
            wake_event = null
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, p_wake_at;

  execute format(
    'update absurd.%I
        set state = ''sleeping''
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id;
end;
$$;

create or replace function absurd.schedule_run (
  p_queue_name text,
  p_run_id uuid,
  p_wake_at timestamptz
)
  returns void
  language sql
as $$
  select absurd.schedule_run($1, $2, $3, null::uuid);
$$;

create or replace function absurd.fail_run (
  p_queue_name text,
  p_run_id uuid,
  p_reason jsonb,
  p_retry_at timestamptz,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
  v_attempt integer;
  v_run_state text;
  v_retry_strategy jsonb;
  v_max_attempts integer;
  v_now timestamptz := absurd.current_time();
  v_next_attempt integer;
  v_delay_seconds double precision := 0;
  v_next_available timestamptz;
  v_first_started timestamptz;
  v_cancellation jsonb;
  v_max_duration bigint;
  v_task_cancel boolean := false;
  v_new_run_id uuid;
  v_task_state_after text;
  v_recorded_attempt integer;
  v_last_attempt_run uuid := p_run_id;
  v_cancelled_at timestamptz := null;
begin
  execute format(
    'select r.task_id, r.attempt, r.state, r.claim_token
       from absurd.%I r
      where r.run_id = $1
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_attempt, v_run_state, v_claim_token
  using p_run_id;

  if v_run_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" cannot be failed in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_run_state not in ('running', 'sleeping') then
    raise exception 'Run "%" cannot be failed in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'select retry_strategy, max_attempts, first_started_at, cancellation
       from absurd.%I
      where task_id = $1
      for update',
    't_' || p_queue_name
  )
  into v_retry_strategy, v_max_attempts, v_first_started, v_cancellation
  using v_task_id;

  execute format(
    'update absurd.%I
        set state = ''failed'',
            claim_token = null,
            wake_event = null,
            failed_at = $2,
            failure_reason = $3
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, v_now, p_reason;

  v_next_attempt := v_attempt + 1;
  v_task_state_after := 'failed';
  v_recorded_attempt := v_attempt;

  if v_max_attempts is null or v_next_attempt <= v_max_attempts then
    if p_retry_at is not null then
      v_next_available := p_retry_at;
    else
      -- Legacy tasks may contain retry strategies that predate validation. If
      -- one is invalid, fail the task permanently rather than wedging the queue.
      begin
        v_delay_seconds := absurd.retry_delay_seconds(v_retry_strategy, v_attempt);
        v_next_available := v_now + (v_delay_seconds * interval '1 second');
      exception
        when sqlstate 'AB003' then
          v_next_available := null;
      end;
    end if;

    if v_next_available < v_now then
      v_next_available := v_now;
    end if;

    if v_cancellation is not null then
      v_max_duration := (v_cancellation->>'max_duration')::bigint;
      if v_max_duration is not null and v_first_started is not null then
        if extract(epoch from (v_next_available - v_first_started)) >= v_max_duration then
          v_task_cancel := true;
        end if;
      end if;
    end if;

    if not v_task_cancel and v_next_available is not null then
      v_task_state_after := case when v_next_available > v_now then 'sleeping' else 'pending' end;
      v_new_run_id := absurd.portable_uuidv7();
      v_recorded_attempt := v_next_attempt;
      v_last_attempt_run := v_new_run_id;
      execute format(
        'insert into absurd.%I (run_id, task_id, attempt, state, available_at, wake_event, event_payload, result, failure_reason)
         values ($1, $2, $3, $4, $5, null, null, null, null)',
        'r_' || p_queue_name
      )
      using v_new_run_id, v_task_id, v_next_attempt, v_task_state_after, v_next_available;
    end if;
  end if;

  if v_task_cancel then
    v_task_state_after := 'cancelled';
    v_cancelled_at := v_now;
    v_recorded_attempt := greatest(v_recorded_attempt, v_attempt);
    v_last_attempt_run := p_run_id;
  end if;

  execute format(
    'update absurd.%I
        set state = $2,
            attempts = greatest(attempts, $3),
            last_attempt_run = $4,
            cancelled_at = coalesce(cancelled_at, $5)
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id, v_task_state_after, v_recorded_attempt, v_last_attempt_run, v_cancelled_at;

  execute format(
    'delete from absurd.%I where run_id = $1',
    'w_' || p_queue_name
  ) using p_run_id;
end;
$$;

create or replace function absurd.fail_run (
  p_queue_name text,
  p_run_id uuid,
  p_reason jsonb,
  p_retry_at timestamptz default null
)
  returns void
  language sql
as $$
  select absurd.fail_run($1, $2, $3, $4, null::uuid);
$$;

create or replace function absurd.set_task_checkpoint_state (
  p_queue_name text,
  p_task_id uuid,
  p_step_name text,
  p_state jsonb,
  p_owner_run uuid,
  p_extend_claim_by integer,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_now timestamptz := absurd.current_time();
  v_new_attempt integer;
  v_existing_attempt integer;
  v_existing_owner uuid;
  v_task_state text;
  v_run_state text;
begin
  if p_step_name is null or length(trim(p_step_name)) = 0 then
    raise exception 'step_name must be provided';
  end if;

  -- A sweep may fail this run while the checkpoint is waiting. Lock and
  -- recheck it before extending the lease or writing any checkpoint.
  execute format(
    'select r.attempt, r.state, t.state, r.claim_token
       from absurd.%I r
       join absurd.%I t on t.task_id = r.task_id
      where r.run_id = $1 and r.task_id = $2
      for update of r',
    'r_' || p_queue_name,
    't_' || p_queue_name
  )
  into v_new_attempt, v_run_state, v_task_state, v_claim_token
  using p_owner_run, p_task_id;

  if v_run_state = 'cancelled' or v_task_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_owner_run, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_new_attempt is null then
    raise exception 'Run "%" not found for checkpoint', p_owner_run;
  end if;

  -- Extend the claim if requested
  if p_extend_claim_by is not null and p_extend_claim_by > 0 then
    execute format(
      'update absurd.%I
          set claim_expires_at = $2 + make_interval(secs => $3)
        where run_id = $1
          and state = ''running''
          and claim_expires_at is not null',
      'r_' || p_queue_name
    )
    using p_owner_run, v_now, p_extend_claim_by;
  end if;

  execute format(
    'select c.owner_run_id,
            r.attempt
       from absurd.%I c
       left join absurd.%I r on r.run_id = c.owner_run_id
      where c.task_id = $1
        and c.checkpoint_name = $2',
    'c_' || p_queue_name,
    'r_' || p_queue_name
  )
  into v_existing_owner, v_existing_attempt
  using p_task_id, p_step_name;

  if v_existing_owner is null or v_existing_attempt is null or v_new_attempt >= v_existing_attempt then
    execute format(
      'insert into absurd.%I (task_id, checkpoint_name, state, status, owner_run_id, updated_at)
       values ($1, $2, $3, ''committed'', $4, $5)
       on conflict (task_id, checkpoint_name)
       do update set state = excluded.state,
                     status = excluded.status,
                     owner_run_id = excluded.owner_run_id,
                     updated_at = excluded.updated_at',
      'c_' || p_queue_name
    ) using p_task_id, p_step_name, p_state, p_owner_run, v_now;
  end if;
end;
$$;

create or replace function absurd.set_task_checkpoint_state (
  p_queue_name text,
  p_task_id uuid,
  p_step_name text,
  p_state jsonb,
  p_owner_run uuid,
  p_extend_claim_by integer default null
)
  returns void
  language sql
as $$
  select absurd.set_task_checkpoint_state($1, $2, $3, $4, $5, $6, null::uuid);
$$;

create or replace function absurd.extend_claim (
  p_queue_name text,
  p_run_id uuid,
  p_extend_by integer,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_now timestamptz := absurd.current_time();
  v_task_state text;
  v_run_state text;
  v_claim_expires_at timestamptz;
begin
  if p_extend_by is null or p_extend_by <= 0 then
    raise exception 'extend_by must be > 0';
  end if;

  execute format(
    'select r.state,
            r.claim_expires_at,
            t.state, r.claim_token
       from absurd.%I r
       join absurd.%I t on t.task_id = r.task_id
      where r.run_id = $1
      for update',
    'r_' || p_queue_name,
    't_' || p_queue_name
  )
  into v_run_state, v_claim_expires_at, v_task_state, v_claim_token
  using p_run_id;

  if v_task_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_run_state is null then
    raise exception 'Run "%" not found in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_run_state <> 'running' then
    raise exception 'Run "%" is not currently running in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_claim_expires_at is null then
    raise exception 'Run "%" does not have an active claim in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'update absurd.%I
        set claim_expires_at = $2 + make_interval(secs => $3)
      where run_id = $1',
    'r_' || p_queue_name
  )
  using p_run_id, v_now, p_extend_by;
end;
$$;

create or replace function absurd.extend_claim (
  p_queue_name text,
  p_run_id uuid,
  p_extend_by integer
)
  returns void
  language sql
as $$
  select absurd.extend_claim($1, $2, $3, null::uuid);
$$;

create or replace function absurd.await_event (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer,
  p_claim_token uuid
)
  returns table (
    should_suspend boolean,
    payload jsonb
  )
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_run_state text;
  v_existing_payload jsonb;
  v_event_payload jsonb;
  v_checkpoint_payload jsonb;
  v_resolved_payload jsonb;
  v_timeout_at timestamptz;
  v_available_at timestamptz;
  v_now timestamptz := absurd.current_time();
  v_task_state text;
  v_wake_event text;
begin
  if p_event_name is null or length(trim(p_event_name)) = 0 then
    raise exception 'event_name must be provided';
  end if;

  if p_timeout is not null then
    if p_timeout < 0 then
      raise exception 'timeout must be non-negative';
    end if;
    v_timeout_at := v_now + (p_timeout::double precision * interval '1 second');
  end if;

  v_available_at := coalesce(v_timeout_at, 'infinity'::timestamptz);

  execute format(
    'select state
       from absurd.%I
      where task_id = $1
        and checkpoint_name = $2',
    'c_' || p_queue_name
  )
  into v_checkpoint_payload
  using p_task_id, p_step_name;

  if v_checkpoint_payload is not null then
    return query select false, v_checkpoint_payload;
    return;
  end if;

  -- Ensure a row exists for this event so we can take a row-level lock.
  --
  -- We use payload IS NULL as the sentinel for "not emitted yet".  emit_event
  -- always writes a non-NULL payload (at minimum JSON null).
  --
  -- Lock ordering is important to avoid deadlocks: await_event locks the event
  -- row first (FOR SHARE) and then the run row (FOR UPDATE).  emit_event
  -- naturally locks the event row via its UPSERT before touching waits/runs.
  execute format(
    'insert into absurd.%I (event_name, payload, emitted_at)
     values ($1, null, ''epoch''::timestamptz)
     on conflict (event_name) do nothing',
    'e_' || p_queue_name
  ) using p_event_name;

  execute format(
    'select 1
       from absurd.%I
      where event_name = $1
      for share',
    'e_' || p_queue_name
  ) using p_event_name;

  execute format(
    'select r.state, r.event_payload, r.wake_event, t.state, r.claim_token
       from absurd.%I r
       join absurd.%I t on t.task_id = r.task_id
      where r.run_id = $1 and r.task_id = $2
      for update',
    'r_' || p_queue_name,
    't_' || p_queue_name
  )
  into v_run_state, v_existing_payload, v_wake_event, v_task_state, v_claim_token
  using p_run_id, p_task_id;

  if v_task_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_run_state is null then
    raise exception 'Run "%" not found while awaiting event', p_run_id;
  end if;

  execute format(
    'select payload
       from absurd.%I
      where event_name = $1',
    'e_' || p_queue_name
  )
  into v_event_payload
  using p_event_name;

  if v_existing_payload is not null then
    execute format(
      'update absurd.%I
          set event_payload = null
        where run_id = $1',
      'r_' || p_queue_name
    ) using p_run_id;

    if v_event_payload is not null and v_event_payload = v_existing_payload then
      v_resolved_payload := v_existing_payload;
    end if;
  end if;

  if v_run_state <> 'running' then
    raise exception 'Run "%" must be running to await events', p_run_id;
  end if;

  if v_resolved_payload is null and v_event_payload is not null then
    v_resolved_payload := v_event_payload;
  end if;

  if v_resolved_payload is not null then
    execute format(
      'insert into absurd.%I (task_id, checkpoint_name, state, status, owner_run_id, updated_at)
       values ($1, $2, $3, ''committed'', $4, $5)
       on conflict (task_id, checkpoint_name)
       do update set state = excluded.state,
                     status = excluded.status,
                     owner_run_id = excluded.owner_run_id,
                     updated_at = excluded.updated_at',
      'c_' || p_queue_name
    ) using p_task_id, p_step_name, v_resolved_payload, p_run_id, v_now;
    return query select false, v_resolved_payload;
    return;
  end if;

  -- Detect if we resumed due to timeout: wake_event matches and payload is null
  if v_resolved_payload is null and v_wake_event = p_event_name and v_existing_payload is null then
    -- Resumed due to timeout; don't re-sleep and don't create a new wait
    execute format(
      'update absurd.%I set wake_event = null where run_id = $1',
      'r_' || p_queue_name
    ) using p_run_id;
    return query select false, null::jsonb;
    return;
  end if;

  execute format(
    'insert into absurd.%I (task_id, run_id, step_name, event_name, timeout_at, created_at)
     values ($1, $2, $3, $4, $5, $6)
     on conflict (run_id, step_name)
     do update set event_name = excluded.event_name,
                   timeout_at = excluded.timeout_at,
                   created_at = excluded.created_at',
    'w_' || p_queue_name
  ) using p_task_id, p_run_id, p_step_name, p_event_name, v_timeout_at, v_now;

  execute format(
    'update absurd.%I
        set state = ''sleeping'',
            claimed_by = null,
            claim_token = null,
            claim_expires_at = null,
            available_at = $3,
            wake_event = $2,
            event_payload = null
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, p_event_name, v_available_at;

  execute format(
    'update absurd.%I
        set state = ''sleeping''
      where task_id = $1',
    't_' || p_queue_name
  ) using p_task_id;

  return query select true, null::jsonb;
  return;
end;
$$;

create or replace function absurd.await_event (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer default null
)
  returns table (
    should_suspend boolean,
    payload jsonb
  )
  language sql
as $$
  select * from absurd.await_event($1, $2, $3, $4, $5, $6, null::uuid);
$$;

create or replace function absurd.cancel_task (
  p_queue_name text,
  p_task_id uuid
)
  returns void
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_task_state text;
begin
  -- Lock active runs before the task row so cancel_task() uses the same
  -- lock acquisition order as complete_run()/fail_run().
  execute format(
    'select run_id
       from absurd.%I
      where task_id = $1
        and state not in (''completed'', ''failed'', ''cancelled'')
      order by run_id
      for update',
    'r_' || p_queue_name
  ) using p_task_id;

  execute format(
    'select state
       from absurd.%I
      where task_id = $1
      for update',
    't_' || p_queue_name
  )
  into v_task_state
  using p_task_id;

  if v_task_state is null then
    raise exception 'Task "%" not found in queue "%"', p_task_id, p_queue_name;
  end if;

  if v_task_state in ('completed', 'failed', 'cancelled') then
    return;
  end if;

  execute format(
    'update absurd.%I
        set state = ''cancelled'',
            cancelled_at = coalesce(cancelled_at, $2)
      where task_id = $1',
    't_' || p_queue_name
  ) using p_task_id, v_now;

  execute format(
    'update absurd.%I
        set state = ''cancelled'',
            claimed_by = null,
            claim_token = null,
            claim_expires_at = null
      where task_id = $1
        and state not in (''completed'', ''failed'', ''cancelled'')',
    'r_' || p_queue_name
  ) using p_task_id;

  execute format(
    'delete from absurd.%I where task_id = $1',
    'w_' || p_queue_name
  ) using p_task_id;
end;
$$;

create or replace function absurd.cleanup_tasks (
  p_queue_name text,
  p_ttl_seconds integer,
  p_limit integer default 1000
)
  returns integer
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_cutoff timestamptz;
  v_deleted_count integer;
  v_task_id_bound uuid;
  v_storage_mode text;
  v_delete_idempotency text := '';
begin
  if p_ttl_seconds is null or p_ttl_seconds < 0 then
    raise exception 'TTL must be a non-negative number of seconds';
  end if;

  v_cutoff := v_now - (p_ttl_seconds * interval '1 second');
  if v_cutoff <= 'epoch'::timestamptz then
    return 0;
  end if;

  -- A task cannot finish before it was spawned. Bound the primary key scan
  -- by creation time, including the entire millisecond containing the cutoff.
  -- The terminal timestamp below is still authoritative for long-lived tasks.
  v_task_id_bound := absurd.uuidv7_floor(v_cutoff + interval '1 millisecond');

  select storage_mode into v_storage_mode
  from absurd.queues
  where queue_name = p_queue_name;

  -- Only partitioned queues store idempotency keys in a separate table.
  if v_storage_mode = 'partitioned' then
    v_delete_idempotency := format(
      'del_idempotency as (
         delete from absurd.%I where task_id in (select task_id from to_delete)
       ),',
      'i_' || p_queue_name
    );
  end if;

  execute format(
    'with to_delete as (
        select t.task_id
          from absurd.%1$I t
          left join absurd.%2$I r on r.run_id = t.last_attempt_run
         where t.task_id < $3
           and t.state in (''completed'', ''failed'', ''cancelled'')
           and case t.state
                 when ''completed'' then r.completed_at
                 when ''failed'' then r.failed_at
                 when ''cancelled'' then t.cancelled_at
               end < $1
         order by t.task_id
         limit $2 for update of t skip locked
     ),
     del_inboxes as (
        delete from absurd.task_inboxes
         where queue_name = $4 and task_id in (select task_id from to_delete)
     ),
     del_children as (
        delete from absurd.task_children
         where queue_name = $4 and parent_task_id in (select task_id from to_delete)
     ),
     del_waits as (
        delete from absurd.%3$I where task_id in (select task_id from to_delete)
     ),
     del_checkpoints as (
        delete from absurd.%4$I where task_id in (select task_id from to_delete)
     ),
     del_runs as (
        delete from absurd.%2$I where task_id in (select task_id from to_delete)
     ),
     %5$s
     del_tasks as (
        delete from absurd.%1$I where task_id in (select task_id from to_delete)
        returning 1
     )
     select count(*) from del_tasks',
    't_' || p_queue_name,
    'r_' || p_queue_name,
    'w_' || p_queue_name,
    'c_' || p_queue_name,
    v_delete_idempotency
  )
  into v_deleted_count
  using v_cutoff, p_limit, v_task_id_bound, p_queue_name;

  return v_deleted_count;
end;
$$;

create or replace function absurd.portable_uuidv7 ()
  returns uuid
  language plpgsql
  volatile
as $$
declare
  ts_ms bigint;
  b bytea;
  rnd bytea;
  i int;
begin
  -- Native uuidv7() uses wall time, even when the session clock is overridden.
  if to_regprocedure('pg_catalog.uuidv7()') is not null
     and nullif(trim(current_setting('absurd.fake_now', true)), '') is null then
    return pg_catalog.uuidv7 ();
  end if;
  ts_ms := floor(extract(epoch from absurd.current_time()) * 1000)::bigint;
  rnd := uuid_send(pg_catalog.gen_random_uuid ());
  b := repeat(E'\\000', 16)::bytea;
  for i in 0..5 loop
    b := set_byte(b, i, ((ts_ms >> ((5 - i) * 8)) & 255)::int);
  end loop;
  for i in 6..15 loop
    b := set_byte(b, i, get_byte(rnd, i));
  end loop;
  b := set_byte(b, 6, ((get_byte(b, 6) & 15) | (7 << 4)));
  b := set_byte(b, 8, ((get_byte(b, 8) & 63) | 128));
  return encode(b, 'hex')::uuid;
end;
$$;


-- Durable event resolutions and explicit emission state.
-- This section is idempotent and may also be reapplied on development schemas
-- that already report "main". Historical timeout outcomes that older versions
-- did not record cannot be reconstructed; all pending waits are preserved.

do $$
declare
  v_queue text;
begin
  for v_queue in select queue_name from absurd.queues order by queue_name
  loop
    -- Only legacy queues need a data migration. The ALTER and the backfill
    -- are in this same atomic block, so column presence marks completion.
    if not exists (
      select 1 from pg_attribute
       where attrelid = format('absurd.%I', 'e_' || v_queue)::regclass
         and attname = 'emitted' and not attisdropped
    ) then
      execute format(
        'alter table absurd.%I add column emitted boolean not null default false',
        'e_' || v_queue
      );
      -- An emitted JSON null is a non-NULL jsonb datum.
      execute format(
        'update absurd.%I set emitted = true where payload is not null',
        'e_' || v_queue
      );
    end if;
    if (select count(*) from pg_attribute
         where attrelid = format('absurd.%I', 'c_' || v_queue)::regclass
           and attname in ('event_name', 'timeout_at') and not attisdropped) < 2 then
      execute format(
        'alter table absurd.%I add column if not exists event_name text,
         add column if not exists timeout_at timestamptz',
        'c_' || v_queue
      );
      execute format(
        'insert into absurd.%I as c (
           task_id, checkpoint_name, state, status, owner_run_id, updated_at,
           event_name, timeout_at
         )
         select distinct on (task_id, step_name)
                task_id, step_name, null, ''event_pending'', run_id,
                absurd.current_time(), event_name, timeout_at
           from absurd.%I
          order by task_id, step_name, created_at desc, run_id desc
         on conflict (task_id, checkpoint_name) do update
            set status = excluded.status,
                event_name = excluded.event_name,
                timeout_at = excluded.timeout_at,
                owner_run_id = excluded.owner_run_id,
                updated_at = excluded.updated_at
          where c.state is null and c.status in (''committed'', ''pending'')',
        'c_' || v_queue, 'w_' || v_queue
      );
    end if;
    execute format(
      'create index if not exists %I on absurd.%I (event_name)
       where status = ''event_pending''',
      ('c_' || v_queue) || '_eni',
      'c_' || v_queue
    );
    execute format(
      'create index if not exists %I on absurd.%I (timeout_at)
       where status = ''event_pending'' and timeout_at is not null',
      ('c_' || v_queue) || '_eti',
      'c_' || v_queue
    );
  end loop;
end;
$$;

-- SDK preload. Keep immutable event outcomes separate from ordinary steps.
-- Three-argument callers retain the original result set.
create or replace function absurd.get_task_checkpoint_states (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_claim_token uuid
)
  returns table (
    checkpoint_name text,
    state jsonb,
    status text,
    owner_run_id uuid,
    updated_at timestamptz
  )
  language plpgsql
as $$
declare
  v_run_task_id uuid;
  v_run_attempt integer;
  v_token uuid;
  v_state text;
begin
  execute format(
    'select task_id, attempt, claim_token, state
       from absurd.%I
      where run_id = $1',
    'r_' || p_queue_name
  )
  into v_run_task_id, v_run_attempt, v_token, v_state
  using p_run_id;

  if v_run_task_id is null then
    raise exception 'Run "%" not found in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_run_task_id <> p_task_id then
    raise exception 'Run "%" does not belong to task "%" in queue "%"', p_run_id, p_task_id, p_queue_name;
  end if;

  perform absurd._check_claim(v_token, p_claim_token);
  if v_state <> 'running' then
    raise exception sqlstate 'AB004' using message = 'The worker claim has been lost';
  end if;

  return query execute format(
    'select c.checkpoint_name,
            c.state,
            c.status,
            c.owner_run_id,
            c.updated_at
       from absurd.%1$I c
       left join absurd.%2$I owner_run on owner_run.run_id = c.owner_run_id
      where c.task_id = $1
        and c.status in (''committed'', ''event_payload'', ''event_timeout'')
        and (owner_run.attempt is null or owner_run.attempt <= $2)
      order by c.updated_at asc',
    'c_' || p_queue_name,
    'r_' || p_queue_name
  ) using p_task_id, v_run_attempt;
end;
$$;

create or replace function absurd._resolve_event_wait (
  p_queue_name text,
  p_task_id uuid,
  p_step_name text,
  p_event_name text,
  p_resolution text,
  p_payload jsonb,
  p_now timestamptz
)
  returns text
  language plpgsql
as $$
declare
  v_status text;
  v_wait record;
  v_run_state text;
  v_woken boolean;
  v_row_count integer;
begin
  if p_resolution not in ('payload', 'timeout') then
    raise exception 'invalid event resolution "%"', p_resolution;
  end if;

  execute format(
    'select status
       from absurd.%I
      where task_id = $1
        and checkpoint_name = $2
      for update',
    'c_' || p_queue_name
  )
  into v_status
  using p_task_id, p_step_name;

  if v_status is null then
    return null;
  end if;
  if v_status <> 'event_pending' then
    return v_status;
  end if;

  execute format(
    'update absurd.%I
        set status = ''event_'' || $3,
            state = case when $3 = ''payload'' then $4 else null end,
            event_name = coalesce(event_name, $5),
            updated_at = $6
      where task_id = $1
        and checkpoint_name = $2
        and status = ''event_pending''',
    'c_' || p_queue_name
  ) using p_task_id, p_step_name, p_resolution, p_payload, p_event_name, p_now;

  -- A wait can have registrations from an earlier failed attempt and the
  -- current attempt. Lock them in a stable order before touching any run.
  for v_wait in
    execute format(
      'select run_id
         from absurd.%I
        where task_id = $1
          and step_name = $2
        order by run_id
        for update',
      'w_' || p_queue_name
    )
    using p_task_id, p_step_name
  loop
    execute format(
      'select state from absurd.%I where run_id = $1 for update',
      'r_' || p_queue_name
    )
    into v_run_state
    using v_wait.run_id;

    v_woken := false;
    if v_run_state = 'sleeping' then
      execute format(
        'update absurd.%I
            set state = ''pending'',
                available_at = case when $3 = ''timeout'' then least(available_at, $2) else $2 end,
                wake_event = case when $3 = ''timeout'' then $4 else null end,
                event_payload = case when $3 = ''payload'' then $5 else null end,
                claimed_by = null,
                claim_expires_at = null,
                claim_token = null
          where run_id = $1
            and state = ''sleeping''',
        'r_' || p_queue_name
      ) using v_wait.run_id, p_now, p_resolution, p_event_name, p_payload;
      get diagnostics v_row_count = row_count;
      v_woken := v_row_count > 0;
    end if;

    if v_woken then
      execute format(
        'update absurd.%I set state = ''pending'' where task_id = $1',
        't_' || p_queue_name
      ) using p_task_id;
    end if;
  end loop;

  execute format(
    'delete from absurd.%I where task_id = $1 and step_name = $2',
    'w_' || p_queue_name
  ) using p_task_id, p_step_name;

  return p_resolution;
end;
$$;

create or replace function absurd._resolve_expired_event_waits (
  p_queue_name text,
  p_now timestamptz,
  p_limit integer
)
  returns void
  language plpgsql
as $$
declare
  v_candidate record;
  v_pending integer;
  v_remaining integer := greatest(coalesce(p_limit, 1), 1);
  v_emitted boolean;
  v_payload jsonb;
begin
  for v_candidate in
    execute format(
      'select task_id, checkpoint_name as step_name, event_name
         from absurd.%I
        where status = ''event_pending''
          and timeout_at is not null
          and timeout_at <= $1
        order by timeout_at
        limit $2',
      'c_' || p_queue_name
    )
    using p_now, v_remaining::bigint + 16
  loop
    -- Do not queue every worker behind one busy event. A failed NOWAIT
    -- rolls back this candidate's locks before trying a bounded lookahead.
    begin
      execute format(
        'select emitted, payload
           from absurd.%I
          where event_name = $1
          for share nowait',
        'e_' || p_queue_name
      )
      into v_emitted, v_payload
      using v_candidate.event_name;

      -- A missing row can only be an unemitted placeholder removed by an older
      -- cleanup version or manual SQL. Resolve the due wait instead of letting
      -- that candidate starve every later bounded sweep.
      if v_emitted is null then
        v_emitted := false;
        v_payload := null;
      end if;

      -- Acquire every remaining potentially blocking row lock before invoking
      -- the shared resolver. NOWAIT also avoids cycles with terminal cleanup.
      execute format(
        'select 1 from absurd.%I
          where task_id = $1 and checkpoint_name = $2 and status = ''event_pending''
          for update nowait', 'c_' || p_queue_name
      ) into v_pending using v_candidate.task_id, v_candidate.step_name;
      if v_pending is null then
        continue;
      end if;
      execute format(
        'select 1 from absurd.%I w
          join absurd.%I r on r.run_id = w.run_id
          join absurd.%I t on t.task_id = w.task_id
         where w.task_id = $1 and w.step_name = $2
         for update of w, r, t nowait',
        'w_' || p_queue_name, 'r_' || p_queue_name, 't_' || p_queue_name
      ) using v_candidate.task_id, v_candidate.step_name;

      if v_emitted then
        perform absurd._resolve_event_wait(
          p_queue_name,
          v_candidate.task_id,
          v_candidate.step_name,
          v_candidate.event_name,
          'payload',
          v_payload,
          p_now
        );
      else
        perform absurd._resolve_event_wait(
          p_queue_name,
          v_candidate.task_id,
          v_candidate.step_name,
          v_candidate.event_name,
          'timeout',
          null,
          p_now
        );
      end if;
      v_remaining := v_remaining - 1;
    exception when lock_not_available then
      continue;
    end;
    exit when v_remaining = 0;
  end loop;
end;
$$;

create or replace function absurd.ensure_queue_tables (p_queue_name text)
  returns void
  language plpgsql
as $$
declare
  v_storage_mode text := 'unpartitioned';
  v_t_suffix text;
  v_r_suffix text;
  v_c_suffix text;
  v_w_suffix text;
  v_t_idempotency_def text;
begin
  perform absurd.validate_queue_name(p_queue_name);

  select storage_mode into v_storage_mode
  from absurd.queues
  where queue_name = p_queue_name;

  v_storage_mode := coalesce(v_storage_mode, 'unpartitioned');

  if v_storage_mode not in ('unpartitioned', 'partitioned') then
    raise exception 'Unsupported queue storage mode "%"', v_storage_mode;
  end if;

  if v_storage_mode = 'partitioned' then
    v_t_suffix := 'partition by range (task_id)';
    v_r_suffix := 'partition by range (run_id)';
    v_c_suffix := 'partition by range (task_id)';
    v_w_suffix := 'partition by range (run_id)';
    v_t_idempotency_def := 'idempotency_key text';
  else
    v_t_suffix := 'with (fillfactor=70)';
    v_r_suffix := 'with (fillfactor=70)';
    v_c_suffix := 'with (fillfactor=70)';
    v_w_suffix := '';
    v_t_idempotency_def := 'idempotency_key text unique';
  end if;

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid primary key,
        task_name text not null,
        params jsonb not null,
        headers jsonb,
        retry_strategy jsonb,
        max_attempts integer,
        cancellation jsonb,
        enqueue_at timestamptz not null default absurd.current_time(),
        first_started_at timestamptz,
        state text not null check (state in (''pending'', ''running'', ''sleeping'', ''completed'', ''failed'', ''cancelled'')),
        attempts integer not null default 0,
        last_attempt_run uuid,
        completed_payload jsonb,
        cancelled_at timestamptz,
        %s
     ) %s',
    't_' || p_queue_name,
    v_t_idempotency_def,
    v_t_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        run_id uuid primary key,
        task_id uuid not null,
        attempt integer not null,
        state text not null check (state in (''pending'', ''running'', ''sleeping'', ''completed'', ''failed'', ''cancelled'')),
        claimed_by text,
        claim_expires_at timestamptz,
        available_at timestamptz not null,
        wake_event text,
        event_payload jsonb,
        started_at timestamptz,
        completed_at timestamptz,
        failed_at timestamptz,
        result jsonb,
        failure_reason jsonb,
        created_at timestamptz not null default absurd.current_time(),
        claim_token uuid
     ) %s',
    'r_' || p_queue_name,
    v_r_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid not null,
        checkpoint_name text not null,
        state jsonb,
        status text not null default ''committed'',
        owner_run_id uuid,
        updated_at timestamptz not null default absurd.current_time(),
        event_name text,
        timeout_at timestamptz,
        primary key (task_id, checkpoint_name)
     ) %s',
    'c_' || p_queue_name,
    v_c_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        event_name text primary key,
        payload jsonb,
        emitted_at timestamptz not null default absurd.current_time(),
        emitted boolean not null default false
     )',
    'e_' || p_queue_name
  );

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid not null,
        run_id uuid not null,
        step_name text not null,
        event_name text not null,
        timeout_at timestamptz,
        created_at timestamptz not null default absurd.current_time(),
        primary key (run_id, step_name)
     ) %s',
    'w_' || p_queue_name,
    v_w_suffix
  );

  if v_storage_mode = 'partitioned' then
    execute format(
      'create table if not exists absurd.%I (
          idempotency_key text primary key,
          task_id uuid not null
       )',
      'i_' || p_queue_name
    );
  end if;

  execute format(
    'create index if not exists %I on absurd.%I (state, available_at)',
    ('r_' || p_queue_name) || '_sai',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)',
    ('r_' || p_queue_name) || '_ti',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (claim_expires_at)
      where state = ''running''
        and claim_expires_at is not null',
    ('r_' || p_queue_name) || '_cei',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)
      where cancellation is not null',
    ('t_' || p_queue_name) || '_ci',
    't_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (event_name)',
    ('w_' || p_queue_name) || '_eni',
    'w_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)',
    ('w_' || p_queue_name) || '_ti',
    'w_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (emitted_at)',
    ('e_' || p_queue_name) || '_eai',
    'e_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (event_name)
      where status = ''event_pending''',
    ('c_' || p_queue_name) || '_eni',
    'c_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (timeout_at)
      where status = ''event_pending''
        and timeout_at is not null',
    ('c_' || p_queue_name) || '_eti',
    'c_' || p_queue_name
  );

  if v_storage_mode = 'partitioned' then
    execute format(
      'create index if not exists %I on absurd.%I (task_id)',
      ('i_' || p_queue_name) || '_ti',
      'i_' || p_queue_name
    );

    perform absurd.ensure_partitions(p_queue_name);
  end if;
end;
$$;

create or replace function absurd._claim_task (
  p_queue_name text,
  p_worker_id text,
  p_claim_timeout integer,
  p_qty integer,
  p_fenced boolean
)
  returns table (
    run_id uuid,
    task_id uuid,
    attempt integer,
    task_name text,
    params jsonb,
    retry_strategy jsonb,
    max_attempts integer,
    headers jsonb,
    wake_event text,
    event_payload jsonb,
    claim_token uuid
  )
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_claim_timeout integer := greatest(coalesce(p_claim_timeout, 30), 0);
  v_worker_id text := coalesce(nullif(p_worker_id, ''), 'worker');
  v_qty integer := greatest(coalesce(p_qty, 1), 1);
  v_claim_until timestamptz := null;
  v_sql text;
  v_expired_run record;
  v_cancel_candidate record;
  v_expired_sweep_limit integer;
begin
  if v_claim_timeout > 0 then
    v_claim_until := v_now + make_interval(secs => v_claim_timeout);
  end if;

  -- Keep claim polling work bounded: process at most v_qty expired leases
  -- and event waits per claim call.
  v_expired_sweep_limit := greatest(v_qty, 1);

  perform absurd._resolve_expired_event_waits(
    p_queue_name,
    v_now,
    v_expired_sweep_limit
  );

  -- Apply cancellation rules before claiming.
  --
  -- Use cancel_task() so lock order stays consistent (runs first, task second)
  -- with complete_run()/fail_run().
  for v_cancel_candidate in
    execute format(
      'select task_id
         from absurd.%I
        where state in (''pending'', ''sleeping'', ''running'')
          and cancellation is not null
          and (
            (
              (cancellation->>''max_delay'')::bigint is not null
              and first_started_at is null
              and extract(epoch from ($1 - enqueue_at)) >= (cancellation->>''max_delay'')::bigint
            )
            or
            (
              (cancellation->>''max_duration'')::bigint is not null
              and first_started_at is not null
              and extract(epoch from ($1 - first_started_at)) >= (cancellation->>''max_duration'')::bigint
            )
          )
        order by task_id',
      't_' || p_queue_name
    )
  using v_now
  loop
    perform absurd.cancel_task(p_queue_name, v_cancel_candidate.task_id);
  end loop;

  for v_expired_run in
    execute format(
      'select run_id,
              claimed_by,
              claim_token,
              claim_expires_at,
              attempt
         from absurd.%I
        where state = ''running''
          and claim_expires_at is not null
          and claim_expires_at <= $1
        order by claim_expires_at, run_id
        limit $2
        for update skip locked',
      'r_' || p_queue_name
    )
  using v_now, v_expired_sweep_limit
  loop
    perform absurd.fail_run(
      p_queue_name,
      v_expired_run.run_id,
      jsonb_strip_nulls(jsonb_build_object(
        'name', '$ClaimTimeout',
        'message', 'worker did not finish task within claim interval',
        'workerId', v_expired_run.claimed_by,
        'claimExpiredAt', v_expired_run.claim_expires_at,
        'attempt', v_expired_run.attempt
      )),
      null,
      v_expired_run.claim_token
    );
  end loop;

  -- Maintenance can create an immediately-available retry using a later
  -- clock reading. Refresh now so that retry is not hidden until the next
  -- poll merely because this claim started a few milliseconds earlier.
  v_now := absurd.current_time();
  if v_claim_timeout > 0 then
    v_claim_until := v_now + make_interval(secs => v_claim_timeout);
  end if;

  v_sql := format(
    'with candidate as (
        select r.run_id
          from absurd.%1$I r
          join absurd.%2$I t on t.task_id = r.task_id
         where r.state in (''pending'', ''sleeping'')
           and t.state in (''pending'', ''sleeping'', ''running'')
           -- Event sleepers are runnable only once their outcome is durable.
           and (r.state <> ''sleeping'' or r.wake_event is null)
           and r.available_at <= $1
         order by r.available_at, r.run_id
         limit $2
         for update skip locked
     ),
     updated as (
        update absurd.%1$I r
           set state = ''running'',
               claimed_by = $3,
               claim_token = case when $5 then gen_random_uuid() end,
               claim_expires_at = $4,
               started_at = $1,
               available_at = $1
         where run_id in (select run_id from candidate)
         returning r.run_id, r.task_id, r.attempt, r.claim_token
     ),
     task_upd as (
        update absurd.%2$I t
           set state = ''running'',
               attempts = greatest(t.attempts, u.attempt),
               first_started_at = coalesce(t.first_started_at, $1),
               last_attempt_run = u.run_id
          from updated u
         where t.task_id = u.task_id
         returning t.task_id
     )
     select
       u.run_id,
       u.task_id,
       u.attempt,
       t.task_name,
       t.params,
       t.retry_strategy,
       t.max_attempts,
       t.headers,
       r.wake_event,
       r.event_payload,
       u.claim_token
     from updated u
     join absurd.%1$I r on r.run_id = u.run_id
     join absurd.%2$I t on t.task_id = u.task_id
     order by r.available_at, u.run_id',
    'r_' || p_queue_name,
    't_' || p_queue_name
  );

  return query execute v_sql using v_now, v_qty, v_worker_id, v_claim_until, p_fenced;
end;
$$;

create or replace function absurd.complete_run (
  p_queue_name text,
  p_run_id uuid,
  p_state jsonb,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
  v_state text;
  v_now timestamptz := absurd.current_time();
begin
  execute format(
    'select task_id, state, claim_token
       from absurd.%I
      where run_id = $1
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_state, v_claim_token
  using p_run_id;

  if v_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;
  if v_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" not found in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_state <> 'running' then
    raise exception 'Run "%" is not currently running in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'update absurd.%I
        set state = ''completed'',
            claim_token = null,
            wake_event = null,
            event_payload = null,
            completed_at = $2,
            result = $3
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, v_now, p_state;

  execute format(
    'update absurd.%I
        set state = ''completed'',
            completed_payload = $2,
            last_attempt_run = $3
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id, p_state, p_run_id;
  perform absurd._publish_child(p_queue_name, v_task_id);
end;
$$;
create or replace function absurd.complete_run (
  p_queue_name text,
  p_run_id uuid,
  p_state jsonb default null
)
  returns void
  language sql
as $$
  select absurd.complete_run($1, $2, $3, null::uuid);
$$;

create or replace function absurd.schedule_run (
  p_queue_name text,
  p_run_id uuid,
  p_wake_at timestamptz,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
begin
  execute format(
    'select task_id, claim_token
       from absurd.%I
      where run_id = $1
        and state = ''running''
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_claim_token
  using p_run_id;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" is not currently running in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'update absurd.%I
        set state = ''sleeping'',
            claimed_by = null,
            claim_token = null,
            claim_expires_at = null,
            available_at = $2,
            wake_event = null,
            event_payload = null
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, p_wake_at;

  execute format(
    'update absurd.%I
        set state = ''sleeping''
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id;
end;
$$;
create or replace function absurd.schedule_run (
  p_queue_name text,
  p_run_id uuid,
  p_wake_at timestamptz
)
  returns void
  language sql
as $$
  select absurd.schedule_run($1, $2, $3, null::uuid);
$$;

create or replace function absurd.fail_run (
  p_queue_name text,
  p_run_id uuid,
  p_reason jsonb,
  p_retry_at timestamptz,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
  v_attempt integer;
  v_run_state text;
  v_retry_strategy jsonb;
  v_max_attempts integer;
  v_now timestamptz := absurd.current_time();
  v_next_attempt integer;
  v_delay_seconds double precision := 0;
  v_next_available timestamptz;
  v_first_started timestamptz;
  v_cancellation jsonb;
  v_max_duration bigint;
  v_task_cancel boolean := false;
  v_new_run_id uuid;
  v_task_state_after text;
  v_recorded_attempt integer;
  v_last_attempt_run uuid := p_run_id;
  v_cancelled_at timestamptz := null;
begin
  execute format(
    'select r.task_id, r.attempt, r.state, r.claim_token
       from absurd.%I r
      where r.run_id = $1
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_attempt, v_run_state, v_claim_token
  using p_run_id;

  if v_run_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" cannot be failed in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_run_state not in ('running', 'sleeping') then
    raise exception 'Run "%" cannot be failed in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'select retry_strategy, max_attempts, first_started_at, cancellation
       from absurd.%I
      where task_id = $1
      for update',
    't_' || p_queue_name
  )
  into v_retry_strategy, v_max_attempts, v_first_started, v_cancellation
  using v_task_id;

  execute format(
    'update absurd.%I
        set state = ''failed'',
            claim_token = null,
            wake_event = null,
            event_payload = null,
            failed_at = $2,
            failure_reason = $3
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, v_now, p_reason;

  v_next_attempt := v_attempt + 1;
  v_task_state_after := 'failed';
  v_recorded_attempt := v_attempt;

  if v_max_attempts is null or v_next_attempt <= v_max_attempts then
    if p_retry_at is not null then
      v_next_available := p_retry_at;
    else
      -- Legacy tasks may contain retry strategies that predate validation. If
      -- one is invalid, fail the task permanently rather than wedging the queue.
      begin
        v_delay_seconds := absurd.retry_delay_seconds(v_retry_strategy, v_attempt);
        v_next_available := v_now + (v_delay_seconds * interval '1 second');
      exception
        when sqlstate 'AB003' then
          v_next_available := null;
      end;
    end if;

    if v_next_available < v_now then
      v_next_available := v_now;
    end if;

    if v_cancellation is not null then
      v_max_duration := (v_cancellation->>'max_duration')::bigint;
      if v_max_duration is not null and v_first_started is not null then
        if extract(epoch from (v_next_available - v_first_started)) >= v_max_duration then
          v_task_cancel := true;
        end if;
      end if;
    end if;

    if not v_task_cancel and v_next_available is not null then
      v_task_state_after := case when v_next_available > v_now then 'sleeping' else 'pending' end;
      v_new_run_id := absurd.portable_uuidv7();
      v_recorded_attempt := v_next_attempt;
      v_last_attempt_run := v_new_run_id;
      execute format(
        'insert into absurd.%I (run_id, task_id, attempt, state, available_at, wake_event, event_payload, result, failure_reason)
         values ($1, $2, $3, $4, $5, null, null, null, null)',
        'r_' || p_queue_name
      )
      using v_new_run_id, v_task_id, v_next_attempt, v_task_state_after, v_next_available;
    end if;
  end if;

  if v_task_cancel then
    v_task_state_after := 'cancelled';
    v_cancelled_at := v_now;
    v_recorded_attempt := greatest(v_recorded_attempt, v_attempt);
    v_last_attempt_run := p_run_id;
  end if;

  execute format(
    'update absurd.%I
        set state = $2,
            attempts = greatest(attempts, $3),
            last_attempt_run = $4,
            cancelled_at = coalesce(cancelled_at, $5)
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id, v_task_state_after, v_recorded_attempt, v_last_attempt_run, v_cancelled_at;
  if v_task_state_after in ('failed', 'cancelled') then
    perform absurd._publish_child(p_queue_name, v_task_id);
  end if;
end;
$$;
create or replace function absurd.fail_run (
  p_queue_name text,
  p_run_id uuid,
  p_reason jsonb,
  p_retry_at timestamptz default null
)
  returns void
  language sql
as $$
  select absurd.fail_run($1, $2, $3, $4, null::uuid);
$$;

create or replace function absurd.set_task_checkpoint_state (
  p_queue_name text,
  p_task_id uuid,
  p_step_name text,
  p_state jsonb,
  p_owner_run uuid,
  p_extend_claim_by integer,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_now timestamptz := absurd.current_time();
  v_new_attempt integer;
  v_existing_attempt integer;
  v_existing_owner uuid;
  v_existing_status text;
  v_inserted integer;
  v_task_state text;
  v_run_state text;
begin
  if p_step_name is null or length(trim(p_step_name)) = 0 then
    raise exception 'step_name must be provided';
  end if;

  -- Insert the final row once. A failed fence below aborts this statement,
  -- including this insert. Only collisions require a second checkpoint read.
  execute format(
    'insert into absurd.%I (
       task_id, checkpoint_name, state, status, owner_run_id, updated_at
     ) values ($1, $2, $3, ''committed'', $4, $5)
     on conflict (task_id, checkpoint_name) do nothing',
    'c_' || p_queue_name
  ) using p_task_id, p_step_name, p_state, p_owner_run, v_now;
  get diagnostics v_inserted = row_count;

  if v_inserted = 0 then
    execute format(
      'select status
         from absurd.%I
        where task_id = $1 and checkpoint_name = $2
        for update',
      'c_' || p_queue_name
    )
    into v_existing_status
    using p_task_id, p_step_name;

    if v_existing_status in ('event_pending', 'event_payload', 'event_timeout') then
      raise exception 'Checkpoint "%" is reserved for an event wait', p_step_name;
    end if;
  end if;

  -- A sweep may fail this run while the checkpoint is waiting. Lock and
  -- recheck it before extending the lease or writing any checkpoint.
  execute format(
    'select r.attempt, r.state, t.state, r.claim_token
       from absurd.%I r
       join absurd.%I t on t.task_id = r.task_id
      where r.run_id = $1 and r.task_id = $2
      for update of r',
    'r_' || p_queue_name,
    't_' || p_queue_name
  )
  into v_new_attempt, v_run_state, v_task_state, v_claim_token
  using p_owner_run, p_task_id;

  if v_run_state = 'cancelled' or v_task_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_owner_run, p_queue_name);
  end if;

  if v_new_attempt is null then
    raise exception 'Run "%" not found for checkpoint', p_owner_run;
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  -- Extend the claim if requested
  if p_extend_claim_by is not null and p_extend_claim_by > 0 then
    execute format(
      'update absurd.%I
          set claim_expires_at = $2 + make_interval(secs => $3)
        where run_id = $1
          and state = ''running''
          and claim_expires_at is not null',
      'r_' || p_queue_name
    )
    using p_owner_run, v_now, p_extend_claim_by;
  end if;

  if v_inserted = 1 then
    return;
  end if;

  execute format(
    'select c.owner_run_id,
            r.attempt
       from absurd.%I c
       left join absurd.%I r on r.run_id = c.owner_run_id
      where c.task_id = $1
        and c.checkpoint_name = $2',
    'c_' || p_queue_name,
    'r_' || p_queue_name
  )
  into v_existing_owner, v_existing_attempt
  using p_task_id, p_step_name;

  if v_existing_owner is null or v_existing_attempt is null or v_new_attempt >= v_existing_attempt then
    execute format(
      'insert into absurd.%I (task_id, checkpoint_name, state, status, owner_run_id, updated_at)
       values ($1, $2, $3, ''committed'', $4, $5)
       on conflict (task_id, checkpoint_name)
       do update set state = excluded.state,
                     status = excluded.status,
                     owner_run_id = excluded.owner_run_id,
                     updated_at = excluded.updated_at',
      'c_' || p_queue_name
    ) using p_task_id, p_step_name, p_state, p_owner_run, v_now;
  end if;
end;
$$;
create or replace function absurd.set_task_checkpoint_state (
  p_queue_name text,
  p_task_id uuid,
  p_step_name text,
  p_state jsonb,
  p_owner_run uuid,
  p_extend_claim_by integer default null
)
  returns void
  language sql
as $$
  select absurd.set_task_checkpoint_state($1, $2, $3, $4, $5, $6, null::uuid);
$$;

create or replace function absurd.await_event_with_resolution (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer,
  p_claim_token uuid
)
  returns table (
    should_suspend boolean,
    resolution text,
    payload jsonb
  )
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_run_state text;
  v_run_attempt integer;
  v_task_state text;
  v_status text;
  v_state jsonb;
  v_owner_run_id uuid;
  v_owner_attempt integer;
  v_wait_event_name text;
  v_timeout_at timestamptz;
  v_proposed_timeout timestamptz;
  v_event_payload jsonb;
  v_event_emitted boolean;
  v_now timestamptz := absurd.current_time();
  v_actual_resolution text;
begin
  if p_event_name is null or length(trim(p_event_name)) = 0 then
    raise exception 'event_name must be provided';
  end if;
  if p_step_name is null or length(trim(p_step_name)) = 0 then
    raise exception 'step_name must be provided';
  end if;
  if p_timeout is not null then
    if p_timeout < 0 then
      raise exception 'timeout must be non-negative';
    end if;
    v_proposed_timeout := v_now + (p_timeout::double precision * interval '1 second');
  end if;

  -- SQL callers can also replay after event cleanup. Validate ownership in
  -- the same snapshot as the immutable result, without taking write locks.
  execute format(
    'select c.status, c.state, r.claim_token
       from absurd.%I c join absurd.%I r on r.task_id = c.task_id
      where c.task_id = $1 and c.checkpoint_name = $2
        and r.run_id = $3 and r.state = ''running''
        and c.status in (''event_payload'', ''event_timeout'')',
    'c_' || p_queue_name, 'r_' || p_queue_name
  ) into v_status, v_state, v_claim_token using p_task_id, p_step_name, p_run_id;
  if v_status is not null then
    perform absurd._check_claim(v_claim_token, p_claim_token);
    if v_status = 'event_payload' and v_state is null then
      raise exception 'Recorded event payload for step "%" is SQL NULL', p_step_name;
    end if;
    return query select false, substr(v_status, 7), v_state;
    return;
  end if;

  -- ON CONFLICT DO NOTHING does not lock the conflicting row. Cleanup can
  -- delete it before FOR SHARE. Never publish a waiter without the lock.
  loop
    execute format(
      'select payload, emitted from absurd.%I
        where event_name = $1 for share',
      'e_' || p_queue_name
    ) into v_event_payload, v_event_emitted using p_event_name;
    exit when v_event_emitted is not null;

    execute format(
      'insert into absurd.%I (event_name, payload, emitted_at, emitted)
       values ($1, null, $2, false)
       on conflict (event_name) do nothing
       returning emitted',
      'e_' || p_queue_name
    ) into v_event_emitted using p_event_name, v_now;
    exit when v_event_emitted is not null;
  end loop;

  -- Create the logical wait record if this is its first registration. The
  -- original event name and deadline are reused on every replay and retry.
  execute format(
    'insert into absurd.%I (
       task_id, checkpoint_name, state, status, owner_run_id, updated_at,
       event_name, timeout_at
     ) values ($1, $2, null, ''event_pending'', $3, $4, $5, $6)
     on conflict (task_id, checkpoint_name) do nothing',
    'c_' || p_queue_name
  ) using p_task_id, p_step_name, p_run_id, v_now, p_event_name, v_proposed_timeout;

  execute format(
    'select status, state, owner_run_id, event_name, timeout_at
       from absurd.%I
      where task_id = $1
        and checkpoint_name = $2
      for update',
    'c_' || p_queue_name
  )
  into v_status, v_state, v_owner_run_id, v_wait_event_name, v_timeout_at
  using p_task_id, p_step_name;

  -- Lock any existing registration before the run. This order is shared with
  -- emit and timeout resolution: event -> checkpoint -> wait -> run -> task.
  execute format(
    'select 1
       from absurd.%I
      where task_id = $1
        and step_name = $2
      for update',
    'w_' || p_queue_name
  ) using p_task_id, p_step_name;

  execute format(
    'select r.state, r.attempt, t.state, r.claim_token
       from absurd.%I r
       join absurd.%I t on t.task_id = r.task_id
      where r.run_id = $1 and r.task_id = $2
      for update of r',
    'r_' || p_queue_name,
    't_' || p_queue_name
  )
  into v_run_state, v_run_attempt, v_task_state, v_claim_token
  using p_run_id, p_task_id;

  if v_run_state is null then
    raise exception 'Run "%" not found while awaiting event', p_run_id;
  end if;
  if v_task_state = 'cancelled' or v_run_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;
  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_run_state <> 'running' then
    raise exception 'Run "%" must be running to await events', p_run_id;
  end if;

  -- Ordinary checkpoints retain their attempt-visibility rules. Internal
  -- event_* records deliberately survive retries and are read only after the
  -- claim fence above.
  if v_status not in ('event_pending', 'event_payload', 'event_timeout')
     and v_owner_run_id is not null then
    execute format(
      'select attempt from absurd.%I where run_id = $1',
      'r_' || p_queue_name
    )
    into v_owner_attempt
    using v_owner_run_id;
    if v_owner_attempt is not null and v_owner_attempt > v_run_attempt then
      raise exception sqlstate 'AB004' using message = 'The worker claim has been lost';
    end if;
  end if;

  if v_status = 'event_payload' then
    if v_state is null then
      raise exception 'Recorded event payload for step "%" is SQL NULL', p_step_name;
    end if;
    execute format(
      'update absurd.%I set wake_event = null, event_payload = null
          where run_id = $1 and (wake_event is not null or event_payload is not null)',
      'r_' || p_queue_name
    ) using p_run_id;
    return query select false, 'payload'::text, v_state;
    return;
  end if;

  if v_status = 'event_timeout' then
    execute format(
      'update absurd.%I set wake_event = null, event_payload = null
          where run_id = $1 and (wake_event is not null or event_payload is not null)',
      'r_' || p_queue_name
    ) using p_run_id;
    return query select false, 'timeout'::text, null::jsonb;
    return;
  end if;

  if v_status = 'event_pending' then
    if v_wait_event_name is distinct from p_event_name then
      raise exception 'Event wait step "%" is already registered for event "%"',
        p_step_name, v_wait_event_name;
    end if;

    if v_event_emitted then
      v_actual_resolution := absurd._resolve_event_wait(
        p_queue_name, p_task_id, p_step_name, p_event_name,
        'payload', v_event_payload, v_now
      );
      execute format(
        'select state from absurd.%I where task_id = $1 and checkpoint_name = $2',
        'c_' || p_queue_name
      ) into v_state using p_task_id, p_step_name;
      execute format(
        'update absurd.%I set wake_event = null, event_payload = null
          where run_id = $1 and (wake_event is not null or event_payload is not null)',
        'r_' || p_queue_name
      ) using p_run_id;
      return query select false, 'payload'::text, v_state;
      return;
    end if;

    if v_timeout_at is not null and v_timeout_at <= v_now then
      v_actual_resolution := absurd._resolve_event_wait(
        p_queue_name, p_task_id, p_step_name, p_event_name,
        'timeout', null, v_now
      );
      execute format(
        'update absurd.%I set wake_event = null, event_payload = null
          where run_id = $1 and (wake_event is not null or event_payload is not null)',
        'r_' || p_queue_name
      ) using p_run_id;
      return query select false, 'timeout'::text, null::jsonb;
      return;
    end if;

    execute format(
      'insert into absurd.%I (task_id, run_id, step_name, event_name, timeout_at, created_at)
       values ($1, $2, $3, $4, $5, $6)
       on conflict (run_id, step_name)
       do update set event_name = excluded.event_name,
                     timeout_at = excluded.timeout_at,
                     created_at = excluded.created_at',
      'w_' || p_queue_name
    ) using p_task_id, p_run_id, p_step_name, p_event_name, v_timeout_at, v_now;

    execute format(
      'update absurd.%I
          set state = ''sleeping'',
              claimed_by = null,
              claim_token = null,
              claim_expires_at = null,
              available_at = coalesce($2, ''infinity''::timestamptz),
              wake_event = $3,
              event_payload = null
        where run_id = $1',
      'r_' || p_queue_name
    ) using p_run_id, v_timeout_at, p_event_name;

    execute format(
      'update absurd.%I set state = ''sleeping'' where task_id = $1',
      't_' || p_queue_name
    ) using p_task_id;

    return query select true, 'pending'::text, null::jsonb;
    return;
  end if;

  -- Compatibility with payload checkpoints written by older versions. JSON
  -- null is a real payload; SQL NULL is not and must never be returned as one.
  if v_state is not null then
    execute format(
      'update absurd.%I set wake_event = null, event_payload = null
          where run_id = $1 and (wake_event is not null or event_payload is not null)',
      'r_' || p_queue_name
    ) using p_run_id;
    return query select false, 'payload'::text, v_state;
    return;
  end if;

  raise exception 'Checkpoint "%" for task "%" has no durable event resolution',
    p_step_name, p_task_id;
end;
$$;
create or replace function absurd.await_event_with_resolution (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer default null
)
  returns table (
    should_suspend boolean,
    resolution text,
    payload jsonb
  )
  language sql
as $$
  select * from absurd.await_event_with_resolution(
    $1, $2, $3, $4, $5, $6, null::uuid
  );
$$;

create or replace function absurd.await_event (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer,
  p_claim_token uuid
)
  returns table (
    should_suspend boolean,
    payload jsonb
  )
  language sql
as $$
  select should_suspend, payload
    from absurd.await_event_with_resolution($1, $2, $3, $4, $5, $6, $7);
$$;
create or replace function absurd.await_event (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer default null
)
  returns table (
    should_suspend boolean,
    payload jsonb
  )
  language sql
as $$
  select should_suspend, payload
    from absurd.await_event_with_resolution($1, $2, $3, $4, $5, $6, null::uuid);
$$;

create or replace function absurd.emit_event (
  p_queue_name text,
  p_event_name text,
  p_payload jsonb default null
)
  returns void
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_payload jsonb := coalesce(p_payload, 'null'::jsonb);
  v_applied integer;
begin
  if p_event_name is null or length(trim(p_event_name)) = 0 then
    raise exception 'event_name must be provided';
  end if;

  -- The event itself is immutable. Resolving waits is a separate, per-wait
  -- decision: every pending wait is broadcast to, but an already-recorded
  -- timeout or payload is never overwritten.
  execute format(
    'insert into absurd.%I as e (event_name, payload, emitted_at, emitted)
     values ($1, $2, $3, true)
     on conflict (event_name)
     do update set payload = excluded.payload,
                   emitted_at = excluded.emitted_at,
                   emitted = true
      where not e.emitted',
    'e_' || p_queue_name
  ) using p_event_name, v_payload, v_now;

  get diagnostics v_applied = row_count;
  if v_applied = 0 then
    return;
  end if;

  -- Lock in checkpoint -> registration -> run -> task order. Each stage
  -- consumes RETURNING rows from the preceding stage. Keep the event lock
  -- until all recipients have a durable outcome, including retrying tasks
  -- that currently have no sleeping run.
  execute format(
    'with recipients as materialized (
       select task_id, checkpoint_name
         from absurd.%1$I
        where event_name = $1 and status = ''event_pending''
        order by task_id, checkpoint_name
        for update
     ), resolved as (
       update absurd.%1$I c
          set status = ''event_payload'', state = $2, updated_at = $3
         from recipients p
        where c.task_id = p.task_id and c.checkpoint_name = p.checkpoint_name
          and c.status = ''event_pending''
        returning c.task_id, c.checkpoint_name
     ), registrations as (
       delete from absurd.%2$I w using resolved d
        where w.task_id = d.task_id and w.step_name = d.checkpoint_name
        returning w.run_id, w.task_id
     ), sleepers as materialized (
       select r.run_id from absurd.%3$I r
         join registrations w on r.run_id = w.run_id and r.task_id = w.task_id
        where r.state = ''sleeping''
        order by r.run_id for update of r
     ), woken as (
       update absurd.%3$I r
          set state = ''pending'', available_at = $3, wake_event = null,
              event_payload = $2, claimed_by = null,
              claim_expires_at = null, claim_token = null
         from sleepers s where r.run_id = s.run_id
        returning r.task_id
     )
     update absurd.%4$I t set state = ''pending''
      where t.task_id in (select task_id from woken)',
    'c_' || p_queue_name, 'w_' || p_queue_name,
    'r_' || p_queue_name, 't_' || p_queue_name
  ) using p_event_name, v_payload, v_now;
end;
$$;

create or replace function absurd.cancel_task (
  p_queue_name text,
  p_task_id uuid
)
  returns void
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_task_state text;
begin
  -- Lock active runs before the task row so cancel_task() uses the same
  -- lock acquisition order as complete_run()/fail_run().
  execute format(
    'select run_id
       from absurd.%I
      where task_id = $1
        and state not in (''completed'', ''failed'', ''cancelled'')
      order by run_id
      for update',
    'r_' || p_queue_name
  ) using p_task_id;

  execute format(
    'select state
       from absurd.%I
      where task_id = $1
      for update',
    't_' || p_queue_name
  )
  into v_task_state
  using p_task_id;

  if v_task_state is null then
    raise exception 'Task "%" not found in queue "%"', p_task_id, p_queue_name;
  end if;

  if v_task_state in ('completed', 'failed', 'cancelled') then
    return;
  end if;

  execute format(
    'update absurd.%I
        set state = ''cancelled'',
            cancelled_at = coalesce(cancelled_at, $2)
      where task_id = $1',
    't_' || p_queue_name
  ) using p_task_id, v_now;

  execute format(
    'update absurd.%I
        set state = ''cancelled'',
            claimed_by = null,
            claim_token = null,
            claim_expires_at = null,
            wake_event = null,
            event_payload = null
      where task_id = $1
        and state not in (''completed'', ''failed'', ''cancelled'')',
    'r_' || p_queue_name
  ) using p_task_id;
  perform absurd._publish_child(p_queue_name, p_task_id);
end;
$$;

create or replace function absurd.cleanup_events (
  p_queue_name text,
  p_ttl_seconds integer,
  p_limit integer default 1000
)
  returns integer
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_cutoff timestamptz;
  v_deleted_count integer;
begin
  if p_ttl_seconds is null or p_ttl_seconds < 0 then
    raise exception 'TTL must be a non-negative number of seconds';
  end if;

  v_cutoff := v_now - (p_ttl_seconds * interval '1 second');

  execute format(
    'with to_delete as (
        select e.event_name
          from absurd.%1$I e
         where e.emitted_at < $1
           and not exists (
             select 1 from absurd.%2$I c
              where c.event_name = e.event_name
                and c.status = ''event_pending''
           )
         order by e.emitted_at
         limit $2 for update of e skip locked
     ),
     del_events as (
        delete from absurd.%1$I e
         where e.event_name in (select event_name from to_delete)
         returning 1
     )
     select count(*) from del_events',
    'e_' || p_queue_name,
    'c_' || p_queue_name
  )
  into v_deleted_count
  using v_cutoff, p_limit;

  return v_deleted_count;
end;
$$;

-- A link belongs to the parent and outlives child task/event retention.
-- No foreign key to either task table: they are per queue and may be
-- partitioned. Queue deletion and parent cleanup own the link lifetime.
create table if not exists absurd.task_children (
  queue_name text not null references absurd.queues(queue_name) on delete cascade,
  parent_task_id uuid not null,
  step_name text not null,
  child_task_id uuid not null,
  initial_run_id uuid not null,
  waiting_run_id uuid,
  outcome jsonb,
  primary key (queue_name, parent_task_id, step_name),
  unique (queue_name, child_task_id),
  check (parent_task_id <> child_task_id),
  check (outcome is null or waiting_run_id is null)
);

-- Serialize first spawns for one parent run. No link lock is needed on
-- replay: child identity never changes. Never attach a caller-selected task.
create or replace function absurd.spawn_child (
  p_queue_name text, p_parent_id uuid, p_run_id uuid, p_claim_token uuid,
  p_step_name text, p_task_name text, p_params jsonb, p_options jsonb default '{}'
)
  returns table (task_id uuid, run_id uuid, attempt integer, created boolean)
  language plpgsql
as $$
declare
  v_token uuid;
  v_child record;
  v_running boolean;
begin
  if nullif(trim(p_step_name), '') is null then
    raise exception 'child step name must be provided';
  end if;
  if p_options ? 'idempotency_key' then
    raise exception 'child identity is scoped to the parent and step';
  end if;
  execute format(
    'select true, claim_token from absurd.%I
      where run_id = $1 and task_id = $2 and state = ''running'' for update',
    'r_' || p_queue_name
  ) into v_running, v_token using p_run_id, p_parent_id;
  if v_running is not true then
    raise exception sqlstate 'AB004' using message = 'Parent run is no longer active';
  end if;
  perform absurd._check_claim(v_token, p_claim_token);

  return query
    select l.child_task_id, l.initial_run_id, 1, false
      from absurd.task_children l
     where l.queue_name = p_queue_name and l.parent_task_id = p_parent_id
       and l.step_name = p_step_name;
  if found then
    return;
  end if;

  select * into strict v_child
    from absurd.spawn_task(p_queue_name, p_task_name, p_params, p_options);
  insert into absurd.task_children
    (queue_name, parent_task_id, step_name, child_task_id, initial_run_id)
  values (p_queue_name, p_parent_id, p_step_name, v_child.task_id, v_child.run_id);
  return query select v_child.task_id, v_child.run_id, v_child.attempt, true;
end;
$$;

-- Wait and publication both lock the link before the waiting run and task.
-- No event name, poller, timeout sweep or worker slot participates.
create or replace function absurd.await_child (
  p_queue_name text, p_parent_id uuid, p_run_id uuid, p_claim_token uuid,
  p_child_id uuid
)
  returns table (should_suspend boolean, outcome jsonb)
  language plpgsql
as $$
declare
  v_token uuid;
  v_outcome jsonb;
  v_running boolean;
begin
  select l.outcome into v_outcome
    from absurd.task_children l
   where l.queue_name = p_queue_name and l.parent_task_id = p_parent_id
     and l.child_task_id = p_child_id for update;
  if not found then
    raise exception 'Task % is not a child of %', p_child_id, p_parent_id;
  end if;

  execute format(
    'select true, claim_token from absurd.%I
      where run_id = $1 and task_id = $2 and state = ''running'' for update',
    'r_' || p_queue_name
  ) into v_running, v_token using p_run_id, p_parent_id;
  if v_running is not true then
    raise exception sqlstate 'AB004' using message = 'Parent run is no longer active';
  end if;
  perform absurd._check_claim(v_token, p_claim_token);
  if v_outcome is not null then
    return query select false, v_outcome;
    return;
  end if;

  update absurd.task_children set waiting_run_id = p_run_id
   where queue_name = p_queue_name and child_task_id = p_child_id;
  execute format(
    'update absurd.%I set state = ''sleeping'', available_at = ''infinity'',
            claimed_by = null, claim_token = null, claim_expires_at = null,
            wake_event = null, event_payload = null where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id;
  execute format(
    'update absurd.%I set state = ''sleeping'' where task_id = $1',
    't_' || p_queue_name
  ) using p_parent_id;
  return query select true, null::jsonb;
end;
$$;

-- Only the first terminal transition publishes. Derive the snapshot from
-- the newly written task/run rows, never from a caller-supplied payload.
create or replace function absurd._publish_child (p_queue_name text, p_child_id uuid)
  returns void
  language plpgsql
as $$
declare
  v_parent uuid;
  v_waiter uuid;
  v_result record;
  v_woke integer;
begin
  select parent_task_id, waiting_run_id into v_parent, v_waiter
    from absurd.task_children
   where queue_name = p_queue_name and child_task_id = p_child_id
     and outcome is null for update;
  if not found then
    return;
  end if;
  select * into strict v_result from absurd.get_task_result(p_queue_name, p_child_id);
  if v_result.state not in ('completed', 'failed', 'cancelled') then
    raise exception 'Child task % has no terminal outcome', p_child_id;
  end if;
  update absurd.task_children
     set outcome = jsonb_build_object('state', v_result.state,
                                      'result', v_result.result,
                                      'failure', v_result.failure_reason),
         waiting_run_id = null
   where queue_name = p_queue_name and child_task_id = p_child_id;
  if v_waiter is null then
    return;
  end if;
  execute format(
    'update absurd.%I set state = ''pending'', available_at = $3
      where run_id = $1 and task_id = $2 and state = ''sleeping''',
    'r_' || p_queue_name
  ) using v_waiter, v_parent, absurd.current_time();
  get diagnostics v_woke = row_count;
  if v_woke = 1 then
    execute format(
      'update absurd.%I set state = ''pending''
        where task_id = $1 and state = ''sleeping'' and last_attempt_run = $2',
      't_' || p_queue_name
    ) using v_parent, v_waiter;
  end if;
end;
$$;

-- A task has one ordered inbox. The active run lock serializes appends,
-- consumption, suspension, and terminal transitions. No polling sweep.
create table if not exists absurd.task_inboxes (
  queue_name text not null references absurd.queues(queue_name) on delete cascade,
  task_id uuid not null,
  sent bigint not null default 0,
  consumed bigint not null default 0,
  waiting_run_id uuid,
  primary key (queue_name, task_id),
  check (consumed between 0 and sent),
  check (waiting_run_id is null or consumed = sent)
);

create table if not exists absurd.inbox_messages (
  queue_name text not null,
  task_id uuid not null,
  seq bigint not null,
  message_id text not null,
  payload jsonb not null,
  consumed_by text,
  primary key (queue_name, task_id, seq),
  unique (queue_name, task_id, message_id),
  foreign key (queue_name, task_id) references absurd.task_inboxes on delete cascade
);
create unique index if not exists inbox_consumed_by
  on absurd.inbox_messages (queue_name, task_id, consumed_by)
  where consumed_by is not null;

-- Producer operation. Like spawn_task, this can participate in the caller's
-- transaction. An acknowledged ID remains retryable until task cleanup.
create or replace function absurd.send_message (
  p_queue_name text, p_task_id uuid, p_message_id text, p_payload jsonb
)
  returns table (seq bigint, created boolean)
  language plpgsql
as $$
declare
  v_run uuid;
  v_state text;
  v_seq bigint;
  v_same boolean;
  v_waiter uuid;
begin
  perform absurd.validate_queue_name(p_queue_name);
  if p_message_id is null or p_message_id !~ '[^[:space:]]' or octet_length(p_message_id) > 512 then
    raise exception 'Message ID must be nonblank and at most 512 bytes';
  end if;
  if p_payload is null then
    raise exception 'SQL NULL is not a message payload. Use JSON null';
  end if;

  -- Run first, then task, matching cancel_task. A concurrent retry can
  -- replace last_attempt_run while we wait. Never append against a stale run.
  execute format(
    'select r.run_id, r.state from absurd.%I r
       join absurd.%I t on t.last_attempt_run = r.run_id and r.task_id = t.task_id
      where t.task_id = $1 and r.state in (''pending'', ''running'', ''sleeping'')
      for update of r', 'r_' || p_queue_name, 't_' || p_queue_name
  ) into v_run, v_state using p_task_id;

  select m.seq, m.payload = p_payload into v_seq, v_same
    from absurd.inbox_messages m
   where m.queue_name = p_queue_name and m.task_id = p_task_id
     and m.message_id = p_message_id;
  if found then
    if not v_same then
      raise exception 'Message ID reused with a different payload';
    end if;
    return query select v_seq, false;
    return;
  end if;
  if v_run is null then
    execute format('select state from absurd.%I where task_id = $1', 't_' || p_queue_name)
      into v_state using p_task_id;
    if v_state in ('pending','running','sleeping') then
      raise exception sqlstate '40001' using message = 'Target run changed. Retry the transaction';
    end if;
    raise exception 'Cannot send to a missing or terminal task';
  end if;

  select waiting_run_id into v_waiter from absurd.task_inboxes
   where queue_name = p_queue_name and task_id = p_task_id;
  insert into absurd.task_inboxes as i (queue_name, task_id, sent)
    values (p_queue_name, p_task_id, 1)
    on conflict (queue_name, task_id) do update
      set sent = i.sent + 1, waiting_run_id = null
    returning sent into v_seq;
  insert into absurd.inbox_messages (queue_name, task_id, seq, message_id, payload)
    values (p_queue_name, p_task_id, v_seq, p_message_id, p_payload);

  if v_waiter = v_run and v_state = 'sleeping' then
    execute format(
      'update absurd.%I set state = ''pending'', available_at = $2 where run_id = $1',
      'r_' || p_queue_name
    ) using v_run, absurd.current_time();
    execute format(
      'update absurd.%I set state = ''pending'' where task_id = $1',
      't_' || p_queue_name
    ) using p_task_id;
  end if;
  return query select v_seq, true;
end;
$$;

-- Bind the next envelope to a deterministic step. The cursor and binding
-- commit together. Replaying a bound step never advances the cursor again.
create or replace function absurd.receive_message (
  p_queue_name text, p_task_id uuid, p_run_id uuid, p_claim_token uuid, p_step_name text
)
  returns table (should_suspend boolean, message jsonb)
  language plpgsql
as $$
declare
  v_running boolean;
  v_token uuid;
  v_seq bigint;
  v_message jsonb;
begin
  perform absurd.validate_queue_name(p_queue_name);
  if p_step_name is null or p_step_name !~ '[^[:space:]]' or octet_length(p_step_name) > 512 then
    raise exception 'Receive step must be nonblank and at most 512 bytes';
  end if;
  execute format(
    'select true, claim_token from absurd.%I
      where run_id = $1 and task_id = $2 and state = ''running'' for update',
    'r_' || p_queue_name
  ) into v_running, v_token using p_run_id, p_task_id;
  if v_running is not true then
    raise exception sqlstate 'AB004' using message = 'Inbox run is no longer active';
  end if;
  perform absurd._check_claim(v_token, p_claim_token);

  select jsonb_build_object('id', message_id, 'sequence', seq, 'payload', payload)
    into v_message from absurd.inbox_messages
   where queue_name = p_queue_name and task_id = p_task_id and consumed_by = p_step_name;
  if found then
    return query select false, v_message;
    return;
  end if;

  update absurd.task_inboxes set consumed = consumed + 1
   where queue_name = p_queue_name and task_id = p_task_id and consumed < sent
   returning consumed into v_seq;
  if found then
    update absurd.inbox_messages set consumed_by = p_step_name
     where queue_name = p_queue_name and task_id = p_task_id and seq = v_seq
       and consumed_by is null
     returning jsonb_build_object('id', message_id, 'sequence', seq, 'payload', payload)
      into strict v_message;
    return query select false, v_message;
    return;
  end if;

  insert into absurd.task_inboxes (queue_name, task_id, waiting_run_id)
    values (p_queue_name, p_task_id, p_run_id)
    on conflict (queue_name, task_id) do update set waiting_run_id = p_run_id;
  execute format(
    'update absurd.%I set state = ''sleeping'', available_at = ''infinity'',
            claimed_by = null, claim_token = null, claim_expires_at = null,
            wake_event = null, event_payload = null where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id;
  execute format(
    'update absurd.%I set state = ''sleeping'' where task_id = $1',
    't_' || p_queue_name
  ) using p_task_id;
  return query select true, null::jsonb;
end;
$$;

-- An identity belongs to a queue incarnation. Task cleanup intentionally
-- leaves the mapping reserved so a delayed start cannot recreate the task.
create table if not exists absurd.workflow_identities (
  queue_name text not null references absurd.queues(queue_name) on delete cascade,
  workflow_id text collate "C" not null check (
    workflow_id ~ '[^[:space:]]' and octet_length(workflow_id) <= 512
  ),
  task_id uuid not null,
  primary key (queue_name, workflow_id),
  unique (queue_name, task_id)
);

create or replace function absurd.lookup_workflow (p_queue_name text, p_workflow_id text)
  returns table (task_id uuid, run_id uuid, attempt integer, state text)
  language plpgsql stable
as $$
begin
  perform absurd.validate_queue_name(p_queue_name);
  return query execute format(
    'select t.task_id, t.last_attempt_run, t.attempts, t.state
       from absurd.workflow_identities i
       join absurd.%I t on t.task_id = i.task_id
      where i.queue_name = $1 and i.workflow_id = $2', 't_' || p_queue_name
  ) using p_queue_name, p_workflow_id;
end;
$$;

create or replace function absurd.send_workflow_message (
  p_queue_name text, p_workflow_id text, p_message_id text, p_payload jsonb
)
  returns table (seq bigint, created boolean)
  language plpgsql
as $$
declare
  v_task uuid;
begin
  select i.task_id into v_task from absurd.workflow_identities i
   where i.queue_name = p_queue_name and i.workflow_id = p_workflow_id;
  if not found then
    raise exception 'Unknown workflow ID';
  end if;
  return query select * from absurd.send_message(p_queue_name, v_task, p_message_id, p_payload);
end;
$$;

-- First start wins. The unique insert serializes competing creators. Only
-- the winner spawns. Its temporary reservation is invisible until commit.
create or replace function absurd.start_workflow (
  p_queue_name text, p_workflow_id text, p_task_name text, p_params jsonb,
  p_options jsonb default '{}', p_message_id text default null,
  p_payload jsonb default null
)
  returns table (task_id uuid, run_id uuid, attempt integer, created boolean)
  language plpgsql
as $$
declare
  v_task uuid;
  v_run uuid;
  v_attempt integer;
  v_created boolean;
  v_type text;
  v_key text;
begin
  perform absurd.validate_queue_name(p_queue_name);
  if p_options ? 'idempotency_key' then
    raise exception 'Workflow ID and idempotency key cannot be combined';
  end if;
  if (p_message_id is null) <> (p_payload is null) then
    raise exception 'Provide message ID and JSON payload together';
  end if;

  insert into absurd.workflow_identities (queue_name, workflow_id, task_id)
    values (p_queue_name, p_workflow_id, absurd.portable_uuidv7())
    on conflict (queue_name, workflow_id) do nothing;
  v_created := found;
  if v_created then
    select s.task_id, s.run_id, s.attempt into strict v_task, v_run, v_attempt
      from absurd.spawn_task(p_queue_name, p_task_name, p_params, p_options) s;
    update absurd.workflow_identities i set task_id = v_task
      where i.queue_name = p_queue_name and i.workflow_id = p_workflow_id;
  else
    execute format(
      'select t.task_id, t.last_attempt_run, t.attempts, t.task_name, t.headers->>''workflow''
         from absurd.workflow_identities i
         join absurd.%I t on t.task_id = i.task_id
        where i.queue_name = $1 and i.workflow_id = $2', 't_' || p_queue_name
    ) into v_task, v_run, v_attempt, v_type, v_key using p_queue_name, p_workflow_id;
    if v_task is null then
      raise exception 'Workflow ID reserved after task cleanup';
    end if;
    if v_type is distinct from p_task_name
       or v_key is distinct from (p_options->'headers'->>'workflow') then
      raise exception 'Workflow ID already bound to another workflow type';
    end if;
  end if;
  if p_message_id is not null then
    perform absurd.send_message(p_queue_name, v_task, p_message_id, p_payload);
  end if;
  return query select v_task, v_run, v_attempt, v_created;
end;
$$;

-- A single fenced preload lets SDKs replay completed futures with no SQL
-- per spawn or await. Keep link names separate from ordinary checkpoint keys.
create or replace function absurd.get_task_execution_state (
  p_queue_name text, p_task_id uuid, p_run_id uuid, p_claim_token uuid
)
  returns table (checkpoint_name text, state jsonb, status text)
  language sql
as $$
  select c.checkpoint_name, c.state, c.status
    from absurd.get_task_checkpoint_states($1, $2, $3, $4) c
  union all
  select l.step_name, jsonb_build_object('task_id', l.child_task_id,
                                        'run_id', l.initial_run_id,
                                        'outcome', l.outcome), 'child_link'
    from absurd.task_children l
   where l.queue_name = $1 and l.parent_task_id = $2
     and l.outcome is not null
  union all
  select m.consumed_by, jsonb_build_object('id', m.message_id, 'sequence', m.seq,
                                          'payload', m.payload), 'inbox_message'
    from absurd.inbox_messages m
   where m.queue_name = $1 and m.task_id = $2 and m.consumed_by is not null
  union all
  select i.workflow_id, 'null'::jsonb, 'workflow_identity'
    from absurd.workflow_identities i
   where i.queue_name = $1 and i.task_id = $2;
$$;

create or replace function absurd.retry_task (
  p_queue_name text,
  p_task_id uuid,
  p_options jsonb default '{}'::jsonb
)
  returns table (
    task_id uuid,
    run_id uuid,
    attempt integer,
    created boolean
  )
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_spawn_new boolean := false;
  v_requested_max_attempts integer;

  v_task_name text;
  v_params jsonb;
  v_headers jsonb;
  v_retry_strategy jsonb;
  v_task_max_attempts integer;
  v_cancellation jsonb;
  v_task_attempts integer;
  v_task_state text;

  v_new_run_id uuid;
  v_new_attempt integer;
  v_spawn_options jsonb;
begin
  if p_options is not null then
    if p_options ? 'spawn_new' then
      v_spawn_new := coalesce((p_options->>'spawn_new')::boolean, false);
    end if;
    if p_options ? 'max_attempts' then
      v_requested_max_attempts := (p_options->>'max_attempts')::int;
      if v_requested_max_attempts is not null and v_requested_max_attempts < 1 then
        raise exception 'max_attempts must be >= 1';
      end if;
    end if;
  end if;

  execute format(
    'select task_name,
            params,
            headers,
            retry_strategy,
            max_attempts,
            cancellation,
            attempts,
            state
       from absurd.%I
      where task_id = $1
      for update',
    't_' || p_queue_name
  )
  into v_task_name,
       v_params,
       v_headers,
       v_retry_strategy,
       v_task_max_attempts,
       v_cancellation,
       v_task_attempts,
       v_task_state
  using p_task_id;

  if v_task_state is null then
    raise exception 'Task "%" not found in queue "%"', p_task_id, p_queue_name;
  end if;

  if v_task_state <> 'failed' then
    raise exception 'Task "%" is not currently failed in queue "%"', p_task_id, p_queue_name;
  end if;

  if v_spawn_new and exists (
    select 1 from absurd.workflow_identities i
     where i.queue_name = p_queue_name and i.task_id = p_task_id
  ) then
    raise exception 'Retry a named workflow in place or start with a new workflow ID';
  end if;

  if v_spawn_new then
    v_spawn_options := jsonb_strip_nulls(jsonb_build_object(
      'headers', v_headers,
      'retry_strategy', v_retry_strategy,
      'max_attempts', coalesce(v_requested_max_attempts, v_task_max_attempts),
      'cancellation', v_cancellation
    ));

    return query
      select s.task_id, s.run_id, s.attempt, s.created
        from absurd.spawn_task(p_queue_name, v_task_name, v_params, v_spawn_options) s;
    return;
  end if;

  if v_requested_max_attempts is null then
    v_requested_max_attempts := coalesce(v_task_max_attempts, v_task_attempts) + 1;
  end if;

  if v_requested_max_attempts <= v_task_attempts then
    raise exception 'max_attempts (%) must be greater than current attempts (%)',
      v_requested_max_attempts,
      v_task_attempts;
  end if;

  v_new_run_id := absurd.portable_uuidv7();
  v_new_attempt := v_task_attempts + 1;

  execute format(
    'insert into absurd.%I (run_id, task_id, attempt, state, available_at, wake_event, event_payload, result, failure_reason)
     values ($1, $2, $3, ''pending'', $4, null, null, null, null)',
    'r_' || p_queue_name
  )
  using v_new_run_id, p_task_id, v_new_attempt, v_now;

  execute format(
    'update absurd.%I
        set state = ''pending'',
            attempts = greatest(attempts, $2),
            max_attempts = $3,
            last_attempt_run = $4,
            cancelled_at = null
      where task_id = $1',
    't_' || p_queue_name
  )
  using p_task_id, v_new_attempt, v_requested_max_attempts, v_new_run_id;

  return query select p_task_id, v_new_run_id, v_new_attempt, false;
end;
$$;
