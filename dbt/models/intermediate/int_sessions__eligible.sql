select s.session_id, s.user_id, s.platform, s.app_version, s.started_at, s.ended_at
from {{ ref('stg_app__sessions') }} as s
inner join {{ ref('int_users__customers') }} as u on s.user_id = u.user_id
where u.deleted_at is null or s.started_at < u.deleted_at
