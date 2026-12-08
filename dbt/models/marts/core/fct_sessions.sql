select session_id, user_id, platform, app_version, started_at, ended_at
from {{ ref('int_sessions__eligible') }}
