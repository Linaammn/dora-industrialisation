-- Q1 : nombre d'événements par jour
USE dora;

SELECT event_date, COUNT(*) AS nb_evenements
FROM processed_events
GROUP BY event_date
ORDER BY event_date;
