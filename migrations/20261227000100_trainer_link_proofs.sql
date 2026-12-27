-- Public fan totals the bots read from Cygames, on the profile or on the club page.
CREATE TABLE IF NOT EXISTS fan_readings (
    reading_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id VARCHAR(255) NOT NULL,
    circle_id BIGINT,
    fans BIGINT,
    careers BIGINT,
    member_of BIGINT,
    last_login_at TIMESTAMPTZ,
    requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    read_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_fan_readings_account
    ON fan_readings (account_id, requested_at DESC);

-- A career's fans are known to the player before it is confirmed and reach the public profile only
-- afterwards. Naming the number first shows that the career is played on this account.
CREATE TABLE IF NOT EXISTS trainer_link_proofs (
    proof_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    account_id VARCHAR(255) NOT NULL,
    career_fans BIGINT NOT NULL CHECK (career_fans > 0),
    fans_before BIGINT,
    before_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    fans_after BIGINT,
    after_at TIMESTAMPTZ,
    replaced_at TIMESTAMPTZ,
    linked BOOLEAN,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_trainer_link_proofs_account
    ON trainer_link_proofs (account_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_trainer_link_proofs_user
    ON trainer_link_proofs (user_id, created_at DESC);

-- The public profile shows when a trainer logged in last. Reporting a login at that moment shows
-- that it happened on this account, or that someone watches the profile very closely.
CREATE TABLE IF NOT EXISTS trainer_logins (
    login_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    account_id VARCHAR(255) NOT NULL,
    reported_at TIMESTAMPTZ NOT NULL,
    public_login_at TIMESTAMPTZ,
    linked BOOLEAN
);

CREATE INDEX IF NOT EXISTS idx_trainer_logins_account
    ON trainer_logins (account_id, reported_at DESC);

CREATE INDEX IF NOT EXISTS idx_trainer_logins_user
    ON trainer_logins (user_id, reported_at DESC);

ALTER TABLE linked_accounts
    ADD COLUMN IF NOT EXISTS verification_method VARCHAR(16) NOT NULL DEFAULT 'comment'
        CHECK (verification_method IN ('comment', 'career', 'login'));

-- A stronger proof takes the trainer back: the profile comment beats a career, and both beat a
-- login.
CREATE OR REPLACE FUNCTION stronger_proof_replaces_links() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM linked_accounts
    WHERE account_id = NEW.account_id
      AND user_id <> NEW.user_id
      AND (verification_method = 'login'
           OR (verification_method = 'career' AND NEW.verification_method = 'comment'));
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS trg_stronger_proof_replaces_links ON linked_accounts;
CREATE TRIGGER trg_stronger_proof_replaces_links
    AFTER INSERT OR UPDATE OF verification_status ON linked_accounts
    FOR EACH ROW
    WHEN (NEW.verification_status = 'verified' AND NEW.verification_method <> 'login')
    EXECUTE FUNCTION stronger_proof_replaces_links();
