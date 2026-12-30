-- VoxRelay AI — Required PostgreSQL Demonstration Query (Official PDF p.2, M03)
-- Lists tomorrow's schedule by technician in Asia/Kolkata timezone using Psycopg 3 parameter binding.
SELECT
    t.technician_id,
    t.full_name AS technician_name,
    v.visit_id,
    c.customer_id,
    c.full_name AS customer_name,
    v.appliance_type,
    lower(fs.slot_range) AT TIME ZONE 'Asia/Kolkata' AS start_ist,
    upper(fs.slot_range) AT TIME ZONE 'Asia/Kolkata' AS end_ist,
    to_char(lower(fs.slot_range) AT TIME ZONE 'Asia/Kolkata', 'YYYY-MM-DD HH24:MI') AS slot_start_ist,
    to_char(upper(fs.slot_range) AT TIME ZONE 'Asia/Kolkata', 'HH24:MI') AS slot_end_ist,
    v.booking_status,
    fs.slot_state,
    fs.is_dispatchable,
    fs.decision_reason,
    v.version
FROM final_schedule fs
JOIN technicians t ON t.technician_id = fs.technician_id
JOIN visits v ON v.visit_id = fs.visit_id
JOIN customers c ON c.customer_id = v.customer_id
WHERE fs.service_date = %(tomorrow_date)s
  AND fs.slot_state IN ('reserved', 'dispatchable')
ORDER BY t.full_name, t.technician_id, lower(fs.slot_range);
