//! Decides between different versions of one race.
//!
//! Ingest marks every version as doubtful as soon as two players of a room disagree. Our engine
//! replays each of them afterwards. If exactly one version comes out right, the others are wrong.

use sqlx::PgPool;
use uuid::Uuid;

/// Call this when the engine is done with a race. Two versions that both come out right stay
/// doubtful, because then one of them was rolled again.
pub(super) async fn settle_with_tables(
    db: &PgPool,
    replay_id: Uuid,
    use_new_tables: bool,
) -> Result<(), sqlx::Error> {
    let sql = if use_new_tables {
        r#"
        WITH room AS (
            SELECT replay_id, race_print, sim_status
            FROM races
            WHERE race_room = (SELECT race_room FROM races WHERE replay_id = $1)
              AND NOT race_findings && ARRAY['not_in_race', 'runner_differs']
        ), replayed AS (
            SELECT race_print FROM room WHERE sim_status = 'verified' GROUP BY race_print
        ), winner AS (
            SELECT race_print FROM replayed
            WHERE (SELECT COUNT(*) FROM replayed) = 1
              AND NOT EXISTS (
                  SELECT 1 FROM room
                  WHERE sim_status = 'pending' AND room.race_print <> replayed.race_print)
        )
        UPDATE race_replays
        SET race_confirmed = race_confirmed AND race_replays.race_print = winner.race_print,
            race_findings = CASE WHEN race_replays.race_print = winner.race_print
                THEN '{}' ELSE ARRAY['room_differs'] END
        FROM room, winner
        WHERE race_replays.replay_id = room.replay_id
        "#
    } else {
        r#"
        WITH room AS (
            SELECT replay_id, race_print, sim_status
            FROM race_replays
            WHERE race_room = (SELECT race_room FROM race_replays WHERE replay_id = $1)
              AND NOT race_findings && ARRAY['not_in_race', 'runner_differs']
        ), replayed AS (
            SELECT race_print FROM room WHERE sim_status = 'verified' GROUP BY race_print
        ), winner AS (
            SELECT race_print FROM replayed
            WHERE (SELECT COUNT(*) FROM replayed) = 1
              AND NOT EXISTS (
                  SELECT 1 FROM room
                  WHERE sim_status = 'pending' AND room.race_print <> replayed.race_print)
        )
        UPDATE race_replays
        SET race_confirmed = race_confirmed AND race_replays.race_print = winner.race_print,
            race_findings = CASE WHEN race_replays.race_print = winner.race_print
                THEN '{}' ELSE ARRAY['room_differs'] END
        FROM room, winner
        WHERE race_replays.replay_id = room.replay_id
        "#
    };
    sqlx::query(sql).bind(replay_id).execute(db).await?;
    Ok(())
}

pub(super) async fn settle(db: &PgPool, replay_id: Uuid) -> Result<(), sqlx::Error> {
    settle_with_tables(db, replay_id, super::race_storage::read_new_race_tables()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_support::TestSchema;

    /// Player, version of the race, what the engine says, confirmed, findings.
    type Upload = (i32, &'static str, &'static str, bool, &'static str);

    async fn settled(uploads: &[Upload]) -> Vec<(bool, String)> {
        let schema = TestSchema::create().await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE race_replays (replay_id UUID DEFAULT gen_random_uuid(), player INT, \
                 race_room BYTEA DEFAULT 'room', race_print BYTEA, sim_status TEXT, \
                 race_confirmed BOOLEAN, race_findings TEXT[]); \
             INSERT INTO race_replays VALUES \
                 (gen_random_uuid(), 99, 'another room', 'x', 'verified', FALSE, '{room_differs}')",
        )
        .execute(&schema.db)
        .await
        .unwrap();
        let mut last = Uuid::nil();
        for (player, print, sim, is_confirmed, findings) in uploads {
            last = sqlx::query_scalar(
                "INSERT INTO race_replays (player, race_print, sim_status, race_confirmed, \
                     race_findings) \
                 VALUES ($1, $2::text::bytea, $3, $4, $5::text::text[]) RETURNING replay_id",
            )
            .bind(player)
            .bind(print)
            .bind(sim)
            .bind(is_confirmed)
            .bind(findings)
            .fetch_one(&schema.db)
            .await
            .unwrap();
        }
        settle(&schema.db, last).await.unwrap();

        let rows: Vec<(i32, bool, String)> = sqlx::query_as(
            "SELECT player, race_confirmed, race_findings::text FROM race_replays ORDER BY player",
        )
        .fetch_all(&schema.db)
        .await
        .unwrap();
        schema.drop().await.unwrap();
        let (other, room) = rows.split_last().unwrap();
        assert_eq!(other.2, "{room_differs}", "another room stays as it is");
        room.iter()
            .map(|(_, is_confirmed, findings)| (*is_confirmed, findings.clone()))
            .collect()
    }

    const DIFFERS: &str = "{room_differs}";

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_changed_race_cannot_spoil_the_honest_one() {
        for forged in ["mismatch", "unverifiable", "setup_only"] {
            let judged = settled(&[
                (1, "honest", "verified", false, DIFFERS),
                (2, "forged", forged, false, DIFFERS),
            ])
            .await;
            assert_eq!(
                judged,
                [(false, "{}".into()), (false, DIFFERS.into())],
                "{forged}"
            );
        }
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn two_players_cannot_outvote_the_engine() {
        let judged = settled(&[
            (1, "honest", "verified", false, DIFFERS),
            (2, "forged", "mismatch", true, "{}"),
            (3, "forged", "mismatch", true, "{}"),
        ])
        .await;
        let refused = (false, DIFFERS.to_owned());
        assert_eq!(judged, [(false, "{}".into()), refused.clone(), refused]);
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn nothing_is_decided_too_early_or_without_the_engine() {
        for other in ["pending", "verified"] {
            let uploads = [
                (1, "one", "verified", false, DIFFERS),
                (2, "other", other, false, DIFFERS),
            ];
            let judged = settled(&uploads).await;
            assert_eq!(judged, vec![(false, DIFFERS.to_owned()); 2], "{other}");
        }
        // Our engine can be wrong about a race that two players saw.
        let both = (1, "one", "mismatch", true, "{}");
        let judged = settled(&[both, (2, "one", "mismatch", true, "{}")]).await;
        assert_eq!(judged, vec![(true, "{}".to_owned()); 2]);
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn an_upload_with_its_own_finding_has_no_say() {
        let judged = settled(&[
            (1, "honest", "verified", false, DIFFERS),
            (2, "rolled again", "verified", false, "{runner_differs}"),
        ])
        .await;
        assert_eq!(
            judged,
            [(false, "{}".into()), (false, "{runner_differs}".into())]
        );
    }
}
