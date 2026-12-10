SELECT * FROM (SELECT 1 AS a) AS t MATCH_RECOGNIZE(PATTERN (a {- b -}* permute(c, d)) DEFINE a AS 1 = 1)
