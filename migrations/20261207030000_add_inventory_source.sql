-- Every inventory row records where it came from: 'memory' (live game read) or 'login' (login payload).

ALTER TABLE trainer_support_roster ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'login';
ALTER TABLE trainer_characters ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'login';
