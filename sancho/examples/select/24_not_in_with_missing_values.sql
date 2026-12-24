SELECT id FROM staff WHERE city NOT IN (SELECT city FROM guests)
