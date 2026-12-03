# Sanity config notes

Results that look like problems but are expected, and the decisions behind the
rules that handle them. Add to this when a rule is relaxed or reshaped because
real data is valid in a way the obvious rule would reject.

## Administrative boundaries: a village id can repeat for town wards

**What the data looks like.** A census town is served as its total record plus
one record per ward, all under the town's village id and on the same polygon.
In Rajpur (Barwani, Madhya Pradesh), `802287` Rajpur and `802288` Palasud each
appear 16 times. One record has the town's total population (20,947 and
10,113), and the other 15 are its wards, which add up to the same totals. Only
the census counts differ between these rows (`TOT_P`, `TOT_M`, `No_HH`, the
SC/ST and literacy splits); the name, codes and geometry are identical.

**Decision.** Ward records are valid data. The admin layer has no uniqueness
rule on village ids:
- "One feature per village id" (`village_id_unique`) was dropped first.
- Its replacement, `census_record_unique` (`unique_together: [vill_ID,
  TOT_P]`, "the same census record appears once"), was dropped too. The layer
  has no ward column, so `TOT_P` only stood in for one: two wards with equal
  populations would be flagged, and it rested on a guess about which repeats
  are wards and which are copies.

**What that leaves unchecked in the vector.** These all pass the admin vector
now, and all are in `TODO.md`:
- a village stored as several features with identical attributes (Bhinay
  `92184`, a village with a detached piece of land);
- records attached to the wrong polygons (Kota / Ladpura, every city ward on
  every city polygon; Hilsa `244753`, one record on seven villages).

The admin sheet's `village_id.unique` still catches the misattached kind,
which spreads one id over several names (Hilsa fails it). The village layers
(`livestock`, `antyodaya`, `facilities_proximity`) still require unique
village ids, so a copied village shows up there.

**In the sheet.** The export sums every record with the same id and name, so a
town's row is its total plus its wards: twice the real population (Rajpur
`802287`: 41,894 against 20,947). No rule can see this, since the sheet's
fields agree with each other.

**Open question.** Adding a ward id (and a total/ward flag) to the layer
would make `unique_together: [vill_ID, <ward id>]` a reliable rule and let the
export sum correctly. To be decided with the team; tracked in `TODO.md`.
