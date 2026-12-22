"""In-running comments (ride_description): trouble in running and run style."""

from pyspark.sql import Column
from pyspark.sql.functions import coalesce, get, lit, lower, regexp_replace, split, trim, when

from data_jockey.conversions.parsing import empty_to_null

# Bad luck: interference or a poor start, which can hide a horse's real
# ability. Not the horse's own faults (jumping mistakes, pulling hard) or
# phrases that are often harmless (switched, eased, wide).
TROUBLE_PATTERN = (
  r"(?i)\b("
  r"hampered|short of room|(no|not) clear run|denied (a )?clear run|bumped|impeded|squeezed|checked"
  r"|stumbled|slowly away|slowly into stride|dwelt|missed (the )?break"
  r")\b"
)
# Run style: where a horse raced early, from the opening clauses of its
# comment ('Tracked leaders, ridden 2f out...'). Leading words that say how,
# not where ('Raced keenly', 'Dwelt', 'Took keen hold') come off first. "Led"
# only counts as a style from the start ('Led', 'Soon led', 'Led until 3rd',
# 'Made all'), not a move later on ('Led 2f out', 'Led 6th'). On 400k
# comments: 96.8% placed; led 11%, prominent 32%, mid-division 27%, rear 27%.
RUN_STYLE_CLAUSES = 3
RUN_STYLE_MODIFIER = (
  r"^((raced|ran|went) (keenly|wide|freely|lazily|awkwardly)|keen(ly)?|took (a )?(fierce |strong )?keen hold"
  r"|dwelt|slowly (away|into stride)|steadied start|(soon )?raced|ran)( and)?\s+"
)
LATER_IN_RACE = r"\b(\d+f|\d+(st|nd|rd|th)|out|final|furlong|home|straight|run-in|approaching|before|over|inside|last)\b"
RUN_STYLE_PATTERNS = [
  (
    1,  # led
    r"^(soon |always |quickly )?(led|made (virtually |nearly )?all|made most|disputed( the)? lead|disputed"
    r"|set (the |a )?(steady |strong |fair |good |modest )?pace|broke well to lead|clear leader|with leader)\b"
    r"(?!.*" + LATER_IN_RACE + r")"
    r"|^led (until|to|till|for|after 1f|early)\b|^(made (virtually |nearly )?all|made most|broke well to lead)",
  ),
  (
    2,  # prominent
    r"^(always |soon )?(tracked (the )?leaders?|tracking (the )?leaders?|chased (the )?leaders?"
    r"|chasing (the )?leaders?|prominent|close up|handy|pressed (the )?leaders?|in touch with (the )?leaders"
    r"|with (the )?leaders|tracked|chased|front rank|up with the pace|on the pace|close to the pace"
    r"|(in )?(a )?(close )?(2nd|second|3rd|third|4th|fourth))\b",
  ),
  (
    3,  # mid-division
    r"^(always |soon |held up |never (better|closer) than )?(in )?(front |rear of |rear |towards rear of )?"
    r"(mid-division|mid division|midfield|in touch|behind leaders|settled behind leaders)\b"
    r"|^held up (in|towards) (mid-division|midfield|touch)|^(held up )?(in )?touch\b"
    r"|^settled (in|behind) (mid|midfield|the leaders|leaders)",
  ),
  (
    4,  # held up / rear
    r"^(always |soon |held up |settled |dropped in |waited with )?(in |towards |at )?(the )?(rear|behind|last|back)\b"
    r"|^held up\b|^waited with\b|^off the pace|^always (behind|in rear|towards rear)|^outpaced (early|in rear)"
    r"|^detached|^in rear",
  ),
]


def had_trouble(ride_description: Column) -> Column:
  """Whether an in-running comment reports bad luck (TROUBLE_PATTERN):
  'Slowly away, hampered 2f out, kept on' -> True. No comment -> NULL."""
  has_comment = empty_to_null(ride_description).isNotNull()

  return (
    when(has_comment, ride_description.rlike(TROUBLE_PATTERN))
    .otherwise(lit(None))
  )


def _clause_style(clause: Column) -> Column:
  text = regexp_replace(trim(clause), r"\.$", "")
  for _ in range(2):
    text = regexp_replace(text, RUN_STYLE_MODIFIER, "")
  style = when(text.rlike(RUN_STYLE_PATTERNS[0][1]), lit(RUN_STYLE_PATTERNS[0][0]))
  for score, pattern in RUN_STYLE_PATTERNS[1:]:
    style = style.when(text.rlike(pattern), lit(score))
  return style.otherwise(lit(None))


def run_style(ride_description: Column) -> Column:
  """Where a horse raced early (RUN_STYLE_PATTERNS): 1 led, 2 prominent, 3
  mid-division, 4 held up / rear, from the first of its comment's opening
  clauses that says. 'Raced keenly, tracked leaders, led 2f out' -> 2. No
  comment, or none of those clauses says -> NULL."""
  clauses = split(lower(ride_description), "[,;]")
  styles = [_clause_style(get(clauses, i)) for i in range(RUN_STYLE_CLAUSES)]
  return coalesce(*styles)
