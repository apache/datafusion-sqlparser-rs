SELECT * FROM a LEFT JOIN b JOIN c ON c.k = b.k ON b.k = a.k CROSS JOIN UNNEST(a.items) WITH ORDINALITY AS t (e, i)
