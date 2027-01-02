-- Lives in its own schema (not `public`) so Supabase's REST API never exposes it to the anon key.
-- Every row is tenant-scoped; the agent can only ever touch its current tenant's rows (enforced in db.py).
create schema if not exists gtm;

create table if not exists gtm.tenants (
  id uuid primary key default gen_random_uuid(),
  name text not null,
  website text,
  created_at timestamptz not null default now()
);

-- Stage 1: understand the company
create table if not exists gtm.company_profiles (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null unique references gtm.tenants on delete cascade,
  name text, website text, one_liner text, product text, pricing text,
  target_market text, value_props jsonb, proof_points jsonb, details jsonb,
  sources jsonb,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);

create table if not exists gtm.competitors (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  name text not null, website text, positioning text, pricing text,
  strengths jsonb, weaknesses jsonb, details jsonb, sources jsonb,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);

-- Free-form facts the agent learns that don't fit a structured table
create table if not exists gtm.knowledge (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  topic text not null, content text not null, source_url text,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);

-- Stage 2: ICP + personas
create table if not exists gtm.icps (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  name text not null, status text not null default 'draft' check (status in ('draft','active','archived')),
  firmographics jsonb, technographics jsonb, buying_triggers jsonb, negative_icp jsonb,
  rationale text, details jsonb,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);

create table if not exists gtm.personas (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  icp_id uuid references gtm.icps on delete cascade,
  name text not null, titles jsonb,
  role text check (role in ('economic_buyer','champion','influencer','user','blocker')),
  pains jsonb, goals jsonb, objections jsonb, details jsonb,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);

-- Stage 3: GTM strategy
create table if not exists gtm.strategies (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  icp_id uuid references gtm.icps on delete set null,
  name text not null, status text not null default 'draft' check (status in ('draft','active','archived')),
  motion text, channels jsonb, messaging_pillars jsonb, funnel jsonb, targets jsonb, constraints jsonb, details jsonb,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);

-- Stage 4: assets. Agent suggests (asset_requests), user uploads (assets), multimodal model evaluates.
create table if not exists gtm.asset_requests (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  name text not null, asset_type text, why text, priority int not null default 2 check (priority between 1 and 3),
  status text not null default 'needed' check (status in ('needed','uploaded','skipped')),
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);

create table if not exists gtm.assets (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  request_id uuid references gtm.asset_requests on delete set null,
  filename text not null, mime_type text, size_bytes int, storage_path text not null,
  score int, evaluation jsonb, extracted jsonb,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);

create table if not exists gtm.chat_messages (
  id bigserial primary key,
  tenant_id uuid not null references gtm.tenants on delete cascade,
  role text not null check (role in ('user','assistant')),
  content text not null, tools jsonb,
  created_at timestamptz not null default now()
);

-- Part 3: outreach. One row per person; the agent plans each prospect individually toward `objective`.
create table if not exists gtm.prospects (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  name text, company text, title text, email text, linkedin_url text,
  data jsonb,               -- the full uploaded row, every column
  research jsonb,           -- LinkedIn profile + company notes gathered before the first touch
  objective text not null,
  status text not null default 'new' check (status in
    ('new','active','engaged','meeting','not_interested','do_not_contact','completed','error')),
  paused boolean not null default false,
  plan text,                -- agent's own words: what it will do next and why
  next_action_at timestamptz default now(),
  flag_level text check (flag_level in ('info','action','done')), flag_reason text,
  li_id text, li_state text, li_chat_id text,   -- li_state: connected | invite_pending | not_connected
  last_email_id text, email_subject text,
  last_synced_at timestamptz, locked_until timestamptz,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);
create unique index if not exists prospects_email_uq on gtm.prospects (tenant_id, lower(email)) where email is not null;
create unique index if not exists prospects_li_uq on gtm.prospects (tenant_id, linkedin_url) where linkedin_url is not null;

-- Standing instructions every prospect agent obeys (cadence, tone, offer); set from the chat.
alter table gtm.tenants add column if not exists outreach_instructions text;
alter table gtm.prospects add column if not exists reply_pending_at timestamptz;  -- they wrote and the agent hasn't handled it yet

-- Timeline of every touch in and out (plus system events like "connection accepted").
create table if not exists gtm.touches (
  id bigserial primary key,
  tenant_id uuid not null references gtm.tenants on delete cascade,
  prospect_id uuid not null references gtm.prospects on delete cascade,
  channel text not null,    -- linkedin_invite | linkedin | email | event | agent | manager
  direction text not null check (direction in ('out','in','event')),
  subject text, body text, external_id text,
  created_at timestamptz not null default now()
);
create unique index if not exists touches_ext_uq on gtm.touches (prospect_id, external_id) where external_id is not null;

do $$ declare t text; begin
  foreach t in array array['company_profiles','competitors','knowledge','icps','personas','strategies','asset_requests','assets','chat_messages','prospects','touches'] loop
    execute format('create index if not exists %1$s_tenant_idx on gtm.%1$s (tenant_id)', t);
  end loop;
end $$;


-- Bring-your-own Unipile: a company's own API key (Fernet-encrypted with SECRET_KEY; null = shared UNIPILE_API_KEY)
-- and the account it sends from per channel (null = first running account behind the key).
alter table gtm.tenants add column if not exists unipile_key_enc text;
alter table gtm.tenants add column if not exists unipile_linkedin_account text;
alter table gtm.tenants add column if not exists unipile_email_account text;

-- Generative dashboard: metric cards the chat agent writes as one SELECT. Each runs read-only as role gtm_cards,
-- which can only see the cards.* views (end of this file). The chat agent's `query` tool uses the same sandbox.
create table if not exists gtm.dashboard_cards (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  title text not null, sql text not null, explanation text not null,
  created_at timestamptz not null default now()
);
create schema if not exists cards;
do $$ begin
  if not exists (select from pg_roles where rolname = 'gtm_cards') then create role gtm_cards nologin; end if;
end $$;
grant gtm_cards to current_user;
revoke all on schema cards from public;
grant usage on schema cards to gtm_cards;

-- Asset files live in Postgres (Render's disk is wiped on every deploy) so the outreach agent can attach them.
create table if not exists gtm.asset_files (
  asset_id uuid primary key references gtm.assets on delete cascade,
  content bytea not null
);

-- Accounts: each user owns their companies. Passwords are scrypt hashes; sessions are random cookie tokens.
create table if not exists gtm.users (
  id uuid primary key default gen_random_uuid(),
  email text not null unique,
  pw_hash text not null,
  created_at timestamptz not null default now()
);
create table if not exists gtm.sessions (
  token text primary key,
  user_id uuid not null references gtm.users on delete cascade,
  created_at timestamptz not null default now()
);
alter table gtm.tenants add column if not exists owner_id uuid references gtm.users on delete cascade;
alter table gtm.tenants add column if not exists outreach_paused boolean not null default false;
alter table gtm.tenants add column if not exists booking_url text;
alter table gtm.tenants add column if not exists outreach_limits jsonb;  -- per-strategy overrides of the hard limits
-- Admins signed up with the access code (APP_PASSWORD): only their companies may use the shared Unipile key.
alter table gtm.users add column if not exists is_admin boolean not null default false;

-- Integrations: each user connects their own Unipile key once; strategies only pick accounts from it.
alter table gtm.users add column if not exists unipile_key_enc text;

-- A user may connect several Unipile keys (e.g. one per client). Old single-key columns fold into this table.
create table if not exists gtm.unipile_keys (id uuid primary key default gen_random_uuid(),
  user_id uuid not null references gtm.users on delete cascade, key_enc text not null, label text, webhook_error text,
  created_at timestamptz not null default now());
insert into gtm.unipile_keys (user_id, key_enc) select id, unipile_key_enc from gtm.users where unipile_key_enc is not null;
update gtm.users set unipile_key_enc = null where unipile_key_enc is not null;
insert into gtm.unipile_keys (user_id, key_enc, label) select owner_id, unipile_key_enc, name from gtm.tenants
  where owner_id is not null and unipile_key_enc is not null;
update gtm.tenants set unipile_key_enc = null where owner_id is not null and unipile_key_enc is not null;

-- Sending hours, enforced by the engine: {"tz": "Africa/Cairo", "days": [6,0,1,2,3], "start": "09:00", "end": "17:00"} (0 = Monday). null = any time.
alter table gtm.tenants add column if not exists send_window jsonb;
alter table gtm.tenants add column if not exists send_blocked text;      -- why the engine can't send right now (e.g. mailbox disconnected)
alter table gtm.prospects add column if not exists sync_error text;      -- last failed Unipile sync; cleared by the next good one

-- 'bounced' = the only address we had is dead. Not an opt-out: a new address reopens them.
do $$ begin
  if not exists (select from pg_constraint where conrelid = 'gtm.prospects'::regclass and conname = 'prospects_status_check'
                 and pg_get_constraintdef(oid) like '%bounced%') then
    alter table gtm.prospects drop constraint if exists prospects_status_check;
    alter table gtm.prospects add constraint prospects_status_check check (status in
      ('new','active','engaged','meeting','not_interested','do_not_contact','completed','bounced','error'));
    -- once, together with the new status: bounces the agent had filed as completed / do_not_contact / still active
    update gtm.prospects p set status = 'bounced', next_action_at = null, updated_at = now(),
           email = (select b.addr from (select substring(t.body from '^Email bounced \((.+)\)$') addr from gtm.touches t
                    where t.prospect_id = p.id and t.body like 'Email bounced (%' order by t.id desc limit 1) b
                    where not exists (select 1 from gtm.prospects o where o.tenant_id = p.tenant_id and lower(o.email) = lower(b.addr)))
     where p.email is null and p.linkedin_url is null and p.li_id is null
       and p.status in ('new','active','completed','do_not_contact')
       and exists (select 1 from gtm.touches t where t.prospect_id = p.id and t.body like 'Email bounced (%')
       and not exists (select 1 from gtm.touches t where t.prospect_id = p.id and t.direction = 'in');
  end if;
end $$;

-- Who changed what in a campaign, and when (append-only).
create table if not exists gtm.audit_log (
  id bigserial primary key,
  tenant_id uuid not null references gtm.tenants on delete cascade,
  actor text not null check (actor in ('agent','user','engine')), action text not null, detail jsonb,
  created_at timestamptz not null default now()
);
create index if not exists audit_log_tenant_idx on gtm.audit_log (tenant_id);

-- Client rules as data: the chat agent writes them (tools.py `outreach_rule`), the engine enforces them before every send.
create table if not exists gtm.outreach_rules (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  kind text not null check (kind in ('hold','stop','message','variant')),
  name text not null,
  rule text not null,       -- hold: SQL condition on prospects p | stop: SELECT returning true/false | message, variant: plain words
  enabled boolean not null default true,
  fired_at timestamptz,     -- stop: when it paused the campaign; cleared once its condition is false again, which re-arms it
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);
create unique index if not exists outreach_rules_name_uq on gtm.outreach_rules (tenant_id, lower(name));
alter table gtm.prospects add column if not exists variant_id uuid references gtm.outreach_rules on delete set null;  -- the pitch this person is testing
alter table gtm.prospects add column if not exists thread_account text;  -- mailbox that holds last_email_id: message ids mean nothing in another one
alter table gtm.prospects add column if not exists research_requested_at timestamptz;  -- research again (the old result stays in use until then)
alter table gtm.tenants add column if not exists paused_reason text;    -- set when a stop rule paused the campaign; null = a person did
alter table gtm.tenants add column if not exists alert_webhook_enc text; -- Slack/Discord webhook for alerts (Fernet-encrypted)
alter table gtm.tenants add column if not exists rule_gaps jsonb;       -- requirements in the instructions that no setting or rule enforces

-- Mailbox health (mailbox.py): which mailbox sent each email, opens, address checks, and one row per sending mailbox.
alter table gtm.touches add column if not exists account text;          -- sending mailbox (Unipile account id)
alter table gtm.touches add column if not exists track_id uuid;         -- set = this email carried the open-tracking image
alter table gtm.touches add column if not exists opened_at timestamptz; -- first open that did not look automated
alter table gtm.touches add column if not exists opens int not null default 0;
alter table gtm.touches add column if not exists bot_opens int not null default 0;
create unique index if not exists touches_track_uq on gtm.touches (track_id) where track_id is not null;
create index if not exists touches_account_idx on gtm.touches (account, created_at) where account is not null;
alter table gtm.prospects add column if not exists email_check jsonb;   -- {address, verdict: ok|bad|risky, raw, at}
alter table gtm.tenants add column if not exists tracking_domain text;  -- own open-tracking domain; null = opens are not tracked
alter table gtm.users add column if not exists mailreach_key_enc text;  -- inbox tests (Fernet-encrypted)
create table if not exists gtm.mailboxes (
  account_id text primary key,
  since timestamptz not null default '2000-01-01',  -- bounces and the ramp count from here; a person resuming the mailbox moves it
  dns jsonb, test jsonb,
  problem text                                       -- kind of problem the owner was last told about
);

-- What agent-written SQL can see: this tenant's rows only. The tenant is found by an unguessable key, so changing the setting
-- can't reach another company. No credentials, sessions, chat or file contents here.
alter table gtm.tenants add column if not exists card_key uuid not null default gen_random_uuid();
do $$ declare t text; begin
  foreach t in array array['prospects','touches','company_profiles','competitors','knowledge','icps','personas','strategies',
                           'asset_requests','assets','dashboard_cards','audit_log','outreach_rules'] loop
    execute format('create or replace view cards.%1$I with (security_barrier) as select * from gtm.%1$I where tenant_id = '
                   '(select id from gtm.tenants where card_key = nullif(current_setting(''cards.key'', true), '''')::uuid)', t);
    execute format('grant select on cards.%I to gtm_cards', t);
  end loop;
end $$;

-- Chats: a strategy has many. The summary is rewritten after each turn (summarized_to = last message it covers) and is what other chats see.
create table if not exists gtm.chats (
  id uuid primary key default gen_random_uuid(),
  tenant_id uuid not null references gtm.tenants on delete cascade,
  title text, summary text, summarized_to bigint not null default 0,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now()
);
create index if not exists chats_tenant_idx on gtm.chats (tenant_id);
alter table gtm.chat_messages add column if not exists chat_id uuid references gtm.chats on delete cascade;
create index if not exists chat_messages_chat_idx on gtm.chat_messages (chat_id);
-- messages from before chats existed become the strategy's first chat
insert into gtm.chats (tenant_id, created_at, updated_at) select tenant_id, min(created_at), max(created_at) from gtm.chat_messages m
  where chat_id is null and not exists (select 1 from gtm.chats c where c.tenant_id = m.tenant_id) group by 1;
update gtm.chat_messages m set chat_id = (select id from gtm.chats c where c.tenant_id = m.tenant_id order by updated_at desc limit 1)
  where chat_id is null;
