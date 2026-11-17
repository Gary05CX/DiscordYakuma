-- Yakuma-only schema. Never migrate another bot's database.
CREATE TABLE yakuma_meta (version INTEGER PRIMARY KEY, identity TEXT NOT NULL);
INSERT INTO yakuma_meta VALUES (1, 'DiscordYakuma');
CREATE TABLE yakuma_records (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    scope TEXT NOT NULL,
    epoch BIGINT NOT NULL,
    stamp BIGINT NOT NULL,
    document TEXT NOT NULL,
    PRIMARY KEY(namespace,id)
);
CREATE INDEX yakuma_records_scope ON yakuma_records(namespace,scope,epoch,stamp);
-- Complete source payloads are preserved as JSON text; query with the driver's JSON functions.
CREATE VIEW channels AS SELECT id,scope,epoch,stamp,document FROM yakuma_records WHERE namespace='channel';
CREATE VIEW messages AS SELECT id,scope,epoch,stamp,document FROM yakuma_records WHERE namespace='message';
CREATE VIEW turn_log AS SELECT id,scope,epoch,stamp,document FROM yakuma_records WHERE namespace='turn';
CREATE VIEW command_log AS SELECT id,scope,epoch,stamp,document FROM yakuma_records WHERE namespace='command';
CREATE VIEW audit_events AS SELECT id,scope,epoch,stamp,document FROM yakuma_records WHERE namespace='audit';
CREATE VIEW manual_memories AS SELECT id,scope,epoch,stamp,document FROM yakuma_records WHERE namespace='manual';
CREATE VIEW message_embeddings AS SELECT id,scope,epoch,stamp,document FROM yakuma_records WHERE namespace='vector';
CREATE VIEW peer_turn_claims AS SELECT id,scope,epoch,stamp,document FROM yakuma_records WHERE namespace='peer';
CREATE VIEW channel_installation_events AS SELECT id,scope,epoch,stamp,document FROM yakuma_records WHERE namespace='installation';
CREATE VIEW journal_receipts AS SELECT id FROM yakuma_records WHERE namespace='receipt';
