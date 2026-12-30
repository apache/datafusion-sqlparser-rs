SELECT CAST(x AS ARRAY(ARRAY(INTEGER))), TRY_CAST(y AS VARCHAR), json_extract(payload, path => '$.a') FROM TABLE(sequence(start => 1, stop => 10))
