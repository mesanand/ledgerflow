{#-
  Turn a raw bank descriptor into a stable merchant key.
    'PURCHASE AUTHORIZED ON 03/14 SQ *BLUE BOTTLE COFFEE'  -> 'BLUE BOTTLE COFFEE'
    'TRADER JOE S #552 CAMBRIDGE MA'                        -> 'TRADER JOE S'
    'AMZN MKTP US*84736251'                                 -> 'AMZN MKTP US'
  Order matters: strip debit-card wrappers, then processor prefixes, then location and
  reference numbers, then punctuation.
-#}
{% macro normalize_merchant(column) -%}
trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(
    upper({{ column }}),
    '^(POS DEBIT |CHECKCARD [0-9]{4} |PURCHASE AUTHORIZED ON [0-9]{2}/[0-9]{2} )', ''),
    '^(SQ \*|TST\* ?|SP \* ?|PAYPAL \*)', ''),
    ' (BOSTON|CAMBRIDGE|SOMERVILLE|BROOKLINE|STOUGHTON|NEW YORK|CHICAGO|SEATTLE|MIAMI|AUSTIN) [A-Z]{2}$', ''),
    '[#*]?(X+|[A-Z]{0,2})-?[0-9]{3,}.*$', ''),
    '[^A-Z0-9&'' ]', ' ', 'g'),
    ' +', ' ', 'g'))
{%- endmacro %}
