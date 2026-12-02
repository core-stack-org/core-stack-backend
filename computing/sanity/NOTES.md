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

**Decision.** Ward records are valid data. "One feature per village id" was
dropped for the admin layer (`village_id_unique`).

**What is still checked.** `census_record_unique`: `unique_together: [vill_ID,
TOT_P]`. The same census record must not appear twice. That still catches a
village stored as several features with identical attributes. In Bhinay
(Ajmer, Rajasthan), `92184`, `92196`, `92199`, `92209` and `92231` are each
two separate polygons (a village with a detached piece of land) carrying the
full village record, so the admin sheet counts their population twice.

**Caveat.** The layer has no ward column, so `TOT_P` stands in for one. Two
wards of one town with exactly the same population would be flagged as a
repeat; it doesn't happen in the tehsils checked so far (Raptadu, Masalia,
Kuttanad, Rajpur, Bhinay). If a ward identifier is ever added to the layer,
use it in place of `TOT_P`.

**Downstream.** The admin sheet aggregates per village id, and the village
layers (`livestock`, `antyodaya`, `facilities_proximity`) still require unique
village ids. Whether ward records should reach them is a separate question.
