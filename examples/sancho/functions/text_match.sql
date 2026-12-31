SELECT sym,
       starts_with(name, 'C') AS starts,
       ends_with(name, 'soft') AS ends,
       contains(name, 'o') AS has_o
FROM stocks
ORDER BY sym
