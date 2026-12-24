SELECT a.id AS left, b.id AS right FROM staff a JOIN staff b ON a.city = b.city AND a.id < b.id
