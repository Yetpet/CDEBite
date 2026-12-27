select ping_id, latitude, longitude
from {{ ref('fct_driver_gps_pings') }}
where latitude is null
   or longitude is null
   or latitude < -90
   or latitude > 90
   or longitude < -180
   or longitude > 180
