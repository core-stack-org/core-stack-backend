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

## Administrative boundaries: a 3-column layer is the SOI fallback

**What the data looks like.** One feature, the whole tehsil polygon, with only
`state`, `district` and `tehsil` (Ri-Bhoi: `MEGHALAYA` / `RI-BHOI` /
`RIBHOI`). `clip_block_from_admin_boundary` (`computing/misc/admin_boundary.py`)
writes it when the district census file is missing or no row's `TEHSIL`
matches the tehsil name: it then takes the tehsil from the SOI tehsil layer,
and cuts census villages to it only when the census file has no `TEHSIL`
column. On prod (3 Dec 2026) every active tehsil checked in Meghalaya (Ri-Bhoi,
East Khasi Hills, South West Khasi Hills), Nagaland (Dimapur, Mokokchung,
Tobu), Manipur (Tadubi) and Arunachal Pradesh (Lower Subansiri) is this
fallback; Assam's have census villages. Several of these "tehsils" are whole
districts, which census sub-districts don't match by name.

**Decision.** It's the expected output when there is no census village data,
not a config problem, so the config stays as it is: `require_all` and the rules
on the census columns fail (about 44 checks). Read that block of failures as
"no census villages for this tehsil", like `canal.vector.empty`. The config
keeps one schema: shortening `require_all` to `[state, district, tehsil]`
wouldn't make the fallback pass (the column rules' `fields` and the expressions
still name the census columns) and would stop catching a missing census column
elsewhere.
