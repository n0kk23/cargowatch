-- name: DetectionEnabled :one
SELECT enabled
FROM cargowatch_detection_mode
WHERE id = 1;

-- name: WriteDetectionMode :exec
INSERT INTO cargowatch_detection_mode (id, enabled) VALUES (1, ?);
