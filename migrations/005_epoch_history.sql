-- Keep each epoch and the snapshots that reference it when the active cycle changes.
-- Existing rows represent the active cycles created by migration 002.
ALTER TABLE account_epochs ADD COLUMN active boolean NOT NULL DEFAULT true;
CREATE UNIQUE INDEX account_epochs_one_active ON account_epochs(mode,account_id) WHERE active;
ALTER TABLE account_epochs DROP CONSTRAINT account_epochs_pkey, ADD PRIMARY KEY(epoch);
