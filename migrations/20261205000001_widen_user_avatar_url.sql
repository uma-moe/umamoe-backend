-- Google profile picture URLs can exceed 512 characters and fail login updates.
ALTER TABLE users
    ALTER COLUMN avatar_url TYPE TEXT;

ALTER TABLE user_identities
    ALTER COLUMN avatar_url TYPE TEXT;
