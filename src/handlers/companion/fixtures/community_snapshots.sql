INSERT INTO community_stat_snapshots VALUES
('pulls-v1',now(),'{
  "community": [
    {
      "mode": "", "region": "", "group_id": 10, "metric": "character", "trainers": 12, "attempts": 30, "hits": 1, "second_hits": 1, "odds": {"high":0.03333333333333333,"middle":0.03333333333333333,"low":0.9333333333333333,"average":1.1}
    },
    {
      "mode": "", "region": "", "group_id": 11, "metric": "support", "trainers": 10, "attempts": 10, "hits": 0, "second_hits": 0, "odds": {"high":0,"middle":0,"low":1,"average":1}
    }
  ],
  "community_totals": {
    "all": {
      "attempts": 40,
      "hits": 1,
      "second_hits": 1,
      "odds": {"high":0.025,"middle":0.025,"low":0.95,"average":1.075}
    },
    "character": {
      "attempts": 30,
      "hits": 1,
      "second_hits": 1,
      "odds": {"high":0.03333333333333333,"middle":0.03333333333333333,"low":0.9333333333333333,"average":1.1}
    },
    "support": {
      "attempts": 10,
      "hits": 0,
      "second_hits": 0,
      "odds": {"high":0,"middle":0,"low":1,"average":1}
    }
  },
  "last_30_days": {
    "community": [
      {
        "mode": "", "region": "", "group_id": 10, "metric": "character", "trainers": 10, "attempts": 10, "hits": 0, "second_hits": 0, "odds": {"high":0,"middle":0,"low":1,"average":1}
      },
      {
        "mode": "", "region": "", "group_id": 11, "metric": "support", "trainers": 10, "attempts": 10, "hits": 0, "second_hits": 0, "odds": {"high":0,"middle":0,"low":1,"average":1}
      }
    ],
    "community_totals": {
      "all": {
        "attempts": 20,
        "hits": 0,
        "second_hits": 0,
        "odds": {"high":0,"middle":0,"low":1,"average":1}
      },
      "support": {
        "attempts": 10,
        "hits": 0,
        "second_hits": 0,
        "odds": {"high":0,"middle":0,"low":1,"average":1}
      },
      "character": {
        "attempts": 10,
        "hits": 0,
        "second_hits": 0,
        "odds": {"high":0,"middle":0,"low":1,"average":1}
      }
    }
  }
}'),
('training-v1',now(),'{
  "community": [
    {
      "mode": "manual",
      "region": "global",
      "group_id": 1,
      "metric": "blue",
      "trainers": 12,
      "attempts": 12,
      "hits": 12
    }
  ]
}'),
('activity-v1',now(),'[
  {
    "month": "2026-03", "banner_id": 10, "gacha_type": "character", "pulls": 12, "free_pulls": 1, "trainers": 12 },
  {
    "month": "2026-03", "banner_id": 11, "gacha_type": "support", "pulls": 10, "free_pulls": 10, "trainers": 10 }
]');
