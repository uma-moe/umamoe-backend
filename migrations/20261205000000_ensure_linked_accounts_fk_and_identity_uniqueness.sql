-- Clean up any linked_accounts rows whose user no longer exists before enforcing the FK.
DELETE FROM linked_accounts la
WHERE NOT EXISTS (
    SELECT 1 FROM users u WHERE u.id = la.user_id
);

-- Ensure linked_accounts.user_id references users(id) with ON DELETE CASCADE.
-- Production was missing this constraint, which caused login-move saved-data checks
-- and account deletion cascades to skip linked_accounts.
DO $$
DECLARE
    non_cascade_fk TEXT;
BEGIN
    FOR non_cascade_fk IN
        SELECT c.conname
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
        WHERE c.contype = 'f'
          AND c.conrelid = 'linked_accounts'::regclass
          AND c.confrelid = 'users'::regclass
          AND cardinality(c.conkey) = 1
          AND a.attname = 'user_id'
          AND c.confdeltype <> 'c'
    LOOP
        EXECUTE format('ALTER TABLE linked_accounts DROP CONSTRAINT %I', non_cascade_fk);
    END LOOP;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
        WHERE c.contype = 'f'
          AND c.conrelid = 'linked_accounts'::regclass
          AND c.confrelid = 'users'::regclass
          AND cardinality(c.conkey) = 1
          AND a.attname = 'user_id'
          AND c.confdeltype = 'c'
    ) THEN
        ALTER TABLE linked_accounts
            ADD CONSTRAINT linked_accounts_user_id_fkey
            FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;
    END IF;
END $$;

-- Enforce at most one login per provider on each account so disconnect and login moves
-- cannot leave an account without usable sign-ins.
CREATE UNIQUE INDEX IF NOT EXISTS idx_user_identities_user_provider
    ON user_identities (user_id, provider);
