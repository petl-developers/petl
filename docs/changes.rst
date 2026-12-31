Changes
=======

Version History
----------------

..
    Please don't add your pull request changes into this document because it becomes a hotspot for merge conflicts.
    All changes will be inserted once before the release, using the title of the pull requests merged since the last version.

..
    Retrieve the merged PRs for including in the changes.rst:
    〉 gh pr list --state=merged --json title,author,number,mergedAt --jq 'sort_by(.mergedAt) | reverse | .[] | "* \(.title)\n  By :user:`\(.author.login)`, :issue:`\(.number)`.\n"' --limit 40
    〉 gh pr list --search 'is:pr state:merged sort:merged-desc merged:>2026-12-01' --json title,author,number --template '{{range .}}* {{.title}}{{println}}  By :user:`{{.author.login}}`, :issue:`{{.number}}`.{{println}}{{println}}{{end}}' --limit 40

..
    The next version number and closed PRs will be inserted at the next line bellow.

Version 1.8.3
~~~~~~~~~~~~~

* Update changes.rst with the changes for v1.8.3
  By :user:`juarezr`, :issue:`1034`.

* Add docstrings to iterfilldown, iterfillright and iterfillleft
  By :user:`HendyGH`, :issue:`1032`.

* Speed up descending external sorts
  By :user:`naslouby-salahe`, :issue:`1031`.

* Support dates in interval searches with include_stop
  By :user:`conorbronsdon`, :issue:`1028`.

* Keep distinct counts in their column on rows wider than the header
  By :user:`Valexander7`, :issue:`1026`.

* docs: add docstrings to element_text_getter and attribute_text_getter in petl.io.xml
  By :user:`HendyGH`, :issue:`1025`.

* Keep repeated source columns distinct in multiple aggregations
  By :user:`wycoding`, :issue:`1024`.

* Sort short rows by their filled key in mergesort()
  By :user:`geng001`, :issue:`1023`.

* Prevent MemorySource reads from discarding appended rows
  By :user:`orxanmammadov`, :issue:`1021`.

* fix: support mixed dictionary keys in unpackdict
  By :user:`leo2783`, :issue:`1020`.

* docs: verify petl from an installed package
  By :user:`sogav21`, :issue:`1017`.

* Send petl tables to Google Sheets
  By :user:`PedroFlores199`, :issue:`1016`.

* Fix skipped rows after a partial read of a cached one-shot iterator
  By :user:`anikaand`, :issue:`1015`.

* docs: add docstrings to iterhdf5 and iterhdf5sorted in petl.io.pytables
  By :user:`HendyGH`, :issue:`1014`.

* Keep times when creating a table from mixed dates and datetimes
  By :user:`ArnavGarg7`, :issue:`1013`.

* Preserve NaNs when clamping values with decimal comparisons
  By :user:`404rez`, :issue:`1012`.

* Validate rowslice arguments
  By :user:`Kulraj69`, :issue:`1010`.

* Validate row counts in head, tail and skip
  By :user:`Kulraj69`, :issue:`1009`.

* Fix selectcontains() TypeError on a missing value
  By :user:`menttii`, :issue:`1007`.

* docs: add docstrings to itertextindex and itersearchindex in petl.io.whoosh
  By :user:`HendyGH`, :issue:`1006`.

* Resolve negative fieldmap indexes against the header
  By :user:`cangercat`, :issue:`1004`.

* Keep iterator rows intact when teeing CSV and TSV
  By :user:`cangercat`, :issue:`1003`.

* Fix unjoin() IndexError on short rows without a key
  By :user:`menttii`, :issue:`1002`.

* Keep appended standard scores under their field names on uneven rows
  By :user:`yuanshane76-lang`, :issue:`1001`.

* Make the fromxml URL test independent of GitHub availability
  By :user:`Thomas-designer33`, :issue:`1000`.

* Make the PyTables and XML test fixtures portable to Windows
  By :user:`Thomas-designer33`, :issue:`999`.

* Preserve differences between close fractions in standardize()
  By :user:`Thomas-designer33`, :issue:`998`.

* Fix selectin() and selectnotin() with values from an iterator
  By :user:`PedroFlores199`, :issue:`996`.

* perf: avoid repeated header conversion when exporting dictionaries
  By :user:`leo2783`, :issue:`995`.

* docs: add docstrings to iterduplicates, iterunique and iterconflicts in petl.transform.dedup
  By :user:`HendyGH`, :issue:`994`.

* Find conflicts() across missing values
  By :user:`himavanthkar`, :issue:`993`.

* Keep the variance of constant float columns at zero
  By :user:`naslouby-salahe`, :issue:`992`.

* Resolve negative row-filter field indices against the header
  By :user:`wycoding`, :issue:`991`.

* Honor explicit float NaN markers when filling missing cells
  By :user:`SleepyBeethoven`, :issue:`990`.

* Handle zero-column tables in sort and mergesort
  By :user:`Chorispora`, :issue:`989`.

* Fill missing negative indexes when values() selects multiple fields
  By :user:`FFspiky`, :issue:`988`.

* Keep matching plain Enum keys in sort-merge joins
  By :user:`resonance-null`, :issue:`987`.

* docs: add docstrings to infer_dtype and construct_dtype in petl.io.numpy
  By :user:`HendyGH`, :issue:`985`.

* Resolve optional and negative field selectors against the header in validate()
  By :user:`cosmoh8sgrass`, :issue:`984`.

* Let limits() handle None and short rows
  By :user:`menttii`, :issue:`983`.

* Show tables in notebooks whatever the system encoding is
  By :user:`sadiqkhzn`, :issue:`982`.

* Pad short rows in fillright and fillleft
  By :user:`abdullahtools90-hub`, :issue:`979`.

* Limit NumPy value sampling to the requested count
  By :user:`Chorispora`, :issue:`977`.

* Document a Polars round trip with existing petl APIs
  By :user:`rahulsinghrajpurohit1432-eng`, :issue:`976`.

* Keep later rows intact when stack starts with an empty input
  By :user:`Valexander7`, :issue:`975`.

* docs: add docstrings to iterjlines and iterdicts in petl.io.json
  By :user:`HendyGH`, :issue:`974`.

* Keep mergesort() output sorted when fields are in another order
  By :user:`PedroFlores199`, :issue:`972`.

* Decompress gzip and bz2 files read from a URL
  By :user:`PedroFlores199`, :issue:`971`.

* docs: add docstrings to getcodec, ColumnsView and itercolumns in petl.io.base
  By :user:`HendyGH`, :issue:`970`.

* Keep the item type of list columns when toavro() samples an empty list
  By :user:`mislam09`, :issue:`969`.

* Exclude the header from NumPy samples to avoid truncating field values
  By :user:`leo-chen-ai`, :issue:`968`.

* docs: add a docstring to petl.comparison.comparable_itemgetter
  By :user:`HendyGH`, :issue:`967`.

* Group by the right field in groupcountdistinctvalues()
  By :user:`PedroFlores199`, :issue:`966`.

* Respect sample in fromjson() with lines=True
  By :user:`PedroFlores199`, :issue:`965`.

* Do not match missing values in search()
  By :user:`PedroFlores199`, :issue:`964`.

* Fit rows to their header in interval joins
  By :user:`PedroFlores199`, :issue:`963`.

* Treat short rows as missing values in recast()
  By :user:`PedroFlores199`, :issue:`962`.

* Respect sort options in diff(), unjoin() and groupselectmin/max()
  By :user:`PedroFlores199`, :issue:`961`.

* Drop false matches from interval searches with include_stop
  By :user:`PedroFlores199`, :issue:`960`.

* Keep capture() and split() values aligned on rows wider than the header
  By :user:`PedroFlores199`, :issue:`959`.

* Keep unpack and unpackdict fields aligned on rows wider than the header
  By :user:`Abitamim`, :issue:`958`.

* docs: add docstrings to the exception classes in petl/errors.py
  By :user:`HendyGH`, :issue:`957`.

* docs: warn that trusted expressions run eval, not a sandbox
  By :user:`Kulraj69`, :issue:`956`.

* transform: give multi-aggregation functions a list of values
  By :user:`Kulraj69`, :issue:`955`.

* Convert repeated columns in convertall()
  By :user:`Boulea7`, :issue:`954`.

* Keep repeated fields introduced by later tables in cat()
  By :user:`Boulea7`, :issue:`951`.

* Identify the input row when rowmap or rowmapmany raises
  By :user:`sshnox`, :issue:`949`.

* Avoid scanning record fields twice on attribute access
  By :user:`sshnox`, :issue:`948`.

* Avoid repeated category scans when building wide pivot tables
  By :user:`Chorispora`, :issue:`947`.

* Keep petl.compat.next importable for frictionless
  By :user:`tb91117`, :issue:`946`.

* Keep Avro values in their named fields when the input omits columns
  By :user:`yutianjiang39`, :issue:`944`.

* Fix false conflicts in merge() with a custom missing value
  By :user:`yutianjiang39`, :issue:`943`.

* Raise FieldSelectionError from antijoin() without a header
  By :user:`LuisFigueroaG`, :issue:`942`.

* Write JSON with the C encoder in tojson and tojsonarrays
  By :user:`felipe1fan`, :issue:`941`.

* Keep addfieldusingcontext results aligned on uneven rows
  By :user:`ChinesePrince07`, :issue:`940`.

* Reject out-of-range negative field indexes in search and searchcomplement
  By :user:`Arham-Begani`, :issue:`936`.

* Support callable keys in sort and issorted
  By :user:`xgbtxy`, :issue:`935`.

* Keep owned database connections open while iterating temporary fromdb views
  By :user:`yutianjiang39`, :issue:`933`.

* Keep facetcolumns keys aligned with the header on ragged rows
  By :user:`HuaTNA`, :issue:`932`.

* Add configurable CSV and TSV text defaults
  By :user:`umrndem`, :issue:`930`.

* Check an untrusted expr() is one expression before asteval runs it
  By :user:`Leeyuno0419`, :issue:`928`.

* Fix negative melt selectors reading the wrong column on ragged rows
  By :user:`cangen185-sudo`, :issue:`926`.

* Reject multiline JSON Lines options before opening the destination
  By :user:`cangen185-sudo`, :issue:`925`.

Version 1.8.2
~~~~~~~~~~~~~

* Update changes.rst with the changes for v1.8.2
  By :user:`juarezr`, :issue:`924`.

* Add fetch-depth option to checkout action in CI workflows that publishes to PyPI and Test PyPI
  By :user:`juarezr`, :issue:`923`.

* Enable PyPI Trusted Publishing in the CI release workflow
  By :user:`juarezr`, :issue:`922`.

* Document validating join keys across snapshots
  By :user:`laotoutou`, :issue:`920`.

* Add asteval dependency to test exec function in the CI
  By :user:`juarezr`, :issue:`918`.

* Fix unjoin() without a key when the value is a field index
  By :user:`Xeltic69`, :issue:`916`.

* Treat short rows as missing values in transpose() and pivot()
  By :user:`Leeyuno0419`, :issue:`915`.

* Treat short rows as missing values in capture(), split() and splitdown()
  By :user:`Leeyuno0419`, :issue:`914`.

* Fix search() IndexError on short rows when a field is given
  By :user:`dylanpulver`, :issue:`913`.

* Fix interval joins ignoring rprefix when lprefix is not given
  By :user:`Xeltic69`, :issue:`912`.

* Recompute row lengths and string patterns on each traversal
  By :user:`FranklinNexus`, :issue:`911`.

* Keep non-integral numbers unchanged in numparser()
  By :user:`dylanpulver`, :issue:`910`.

* Fix dictlookup and recordlookup IndexError on short rows
  By :user:`dylanpulver`, :issue:`909`.

* Add a tabulate decorator for generator-backed tables
  By :user:`FranklinNexus`, :issue:`908`.

* Fix hashantijoin IndexError on rows missing the key
  By :user:`dylanpulver`, :issue:`907`.

* Treat short rows as missing values in distinct(), duplicates(), unique() and conflicts()
  By :user:`Leeyuno0419`, :issue:`906`.

* Fix complement() and intersection() missing rows shorter or longer than the header
  By :user:`Leeyuno0419`, :issue:`905`.

* Document CI checks and the release workflow
  By :user:`FranklinNexus`, :issue:`904`.

* Keep CSV and TSV field names when a header iterator is read again
  By :user:`anlonely`, :issue:`903`.

* Select expr() implementation per call instead of caching the first choice
  By :user:`emreocell`, :issue:`902`.

* Hide internal module paths in API reference signatures
  By :user:`FranklinNexus`, :issue:`901`.

* docs: archive remaining related-work links
  By :user:`NginxL`, :issue:`900`.

* Fix lookup and lookupone IndexError on short rows
  By :user:`dylanpulver`, :issue:`899`.

* Fix unpackdict with iterator keys
  By :user:`TheVoidJulius`, :issue:`898`.

* fix(clampvalues): validate field early, guard ragged rows, skip booleans
  By :user:`Songram-Biswas`, :issue:`896`.

* Restore petl.base as the I/O base module
  By :user:`TheVoidJulius`, :issue:`895`.

* Fix leftjoin and outerjoin dropping None-key rows when the right table is empty
  By :user:`dylanpulver`, :issue:`894`.

* Restore PyF, SAS and IncPy references in Related Work
  By :user:`FranklinNexus`, :issue:`892`.

* Fix quoting in the optional dependency install example
  By :user:`2000gautammehta-cell`, :issue:`891`.

* docs: document the onlinestats helper
  By :user:`HendyGH`, :issue:`890`.

* Refactor source code sorting imports statements and removing python2.x compatibility shims
  By :user:`juarezr`, :issue:`889`.

Version 1.8.1
~~~~~~~~~~~~~

* Fix pytables remote code execution via auto-unpickled HDF5 attributes
  By :user:`juarezr`, :issue:`884`.

* Fix recast TypeError when keyfields inference is empty (#821)
  By :user:`Kulraj69`, :issue:`883`.

* Document single-pass materialization of dicts
  By :user:`eggbiscuit`, :issue:`882`.

* Replace Python 2 iterator aliases with native functions
  By :user:`KingReaper6940`, :issue:`881`.

* Include the signed 32-bit minimum in SQL Integer inference
  By :user:`KingReaper6940`, :issue:`880`.

* Treat short rows as missing values in unpackdict()
  By :user:`Kulraj69`, :issue:`879`.

* Remove obsolete Python 2 long handling
  By :user:`KingReaper6940`, :issue:`878`.

* Resolve standardize field indexes against the header
  By :user:`Kulraj69`, :issue:`877`.

* Close isolated fromdb iterators before database teardown
  By :user:`eggbiscuit`, :issue:`876`.

* Add strip_nulls option to fromcsv and fromtsv
  By :user:`yutianjiang39`, :issue:`875`.

* Keep online mean finite when the weighted numerator overflows
  By :user:`Kulraj69`, :issue:`874`.

* Avoid intermediate overflow in finite online variance
  By :user:`Kulraj69`, :issue:`873`.

* Align look() columns by display width, not code point count
  By :user:`sniwas`, :issue:`872`.

* Allow field indexes in unpackdict
  By :user:`SanketCSakhare`, :issue:`869`.

* Preserve VBA projects when updating Excel sheets with toxlsx
  By :user:`yutianjiang39`, :issue:`868`.

* Preserve offending values in validation reports for column zero and empty field names
  By :user:`yutianjiang39`, :issue:`867`.

* Yield complete unflatten rows before reading more input
  By :user:`yutianjiang39`, :issue:`866`.

* Avoid duplicate default seeds for tables created in the same clock tick
  By :user:`yutianjiang39`, :issue:`865`.

* Preserve all columns when transposing a one-shot iterator
  By :user:`yutianjiang39`, :issue:`864`.

* Link the ETL with Python tutorial from the documentation index
  By :user:`yutianjiang39`, :issue:`863`.

* fix: pad short rows when mergesort selects output columns
  By :user:`Aschenbath`, :issue:`862`.

* fix: use consistent mixed-type ordering in unkeyed mergesort
  By :user:`Aschenbath`, :issue:`861`.

* fix: retain dictionary rows supplied by one-shot iterators
  By :user:`Aschenbath`, :issue:`860`.

* fix: avoid duplicate cached rows during interleaved reads
  By :user:`Aschenbath`, :issue:`859`.

* fix: retain iterator headers in concatenated and merged views
  By :user:`Aschenbath`, :issue:`858`.

* fix: accept one positional field name in pushheader
  By :user:`Aschenbath`, :issue:`857`.

* fix: preserve UTC offsets when parsing time values
  By :user:`Aschenbath`, :issue:`856`.

* fix: resolve conversion indexes against the table header
  By :user:`Aschenbath`, :issue:`855`.

* fix: keep numeric header values aligned when sorting columns
  By :user:`Aschenbath`, :issue:`854`.

* fix: retain explicitly supplied distinct count field names
  By :user:`Aschenbath`, :issue:`853`.

* fix: reuse the input header when rowgroupmap omits it
  By :user:`Aschenbath`, :issue:`851`.

* fix: resolve cut and filldown indexes against the header
  By :user:`Aschenbath`, :issue:`850`.

* fix: retain added field definitions across repeated traversals
  By :user:`Aschenbath`, :issue:`849`.

* fix: preserve null entries in inferred Avro array fields
  By :user:`Aschenbath`, :issue:`848`.

* fix: preserve microseconds in inferred Avro temporal fields
  By :user:`Aschenbath`, :issue:`847`.

* Write the teetext epilogue for empty input
  By :user:`yutianjiang39`, :issue:`845`.

* Honor record reader schema field order in fromavro
  By :user:`yutianjiang39`, :issue:`844`.

* Resolve negative clamp field indexes against the header
  By :user:`Kulraj69`, :issue:`843`.

Version 1.8.0
~~~~~~~~~~~~~

* Pad short rows before ``filldown()`` so missing cells can inherit prior
  values without raising ``IndexError``.
  By :user:`Kulraj69`, :issue:`840`.
  
* Keep header, row-length and assertion-constraint checks active in
  ``validate()`` when Python is run with ``-O`` or ``-OO``.
  By :user:`fbirds5230`, :issue:`839`.

* Add ``petl.config.temp_dir`` to set the directory for on-disk sorts and
  generator-backed ``fromdicts()`` caches. :issue:`838`.
  By :user:`Arham-Begani`, :issue:`838`.

* Keep added column values aligned with their header when input rows are short
  or long in ``addcolumn()``.
  By :user:`wiink`, :issue:`833`.

* Drop support for Python 2.7. The minimum supported version is Python 3.6.
  Bugfixes for Python 2.7 users continue on the ``1.7.x`` maintenance branch.
  By :user:`juarezr`, :issue:`478`.

* Name the key fields of ``aggregate()`` after the header when the key is
  given by field index. The output header used the index itself, e.g.
  ``(0, 'value')`` instead of ``('foo', 'value')``. Negative indexes count
  from the end of the header, and indexes outside the header raise
  ``FieldSelectionError``.
  By :user:`LuisFigueroaG`, :issue:`832`.

* Accept field indexes as the source fields of multiple aggregations in
  ``aggregate()``, e.g. ``{'sumbar': (1, sum)}``, which raised ``ValueError``
  before. Negative indexes count from the end of the header, and indexes
  outside the header raise ``FieldSelectionError``. Multiple aggregations of
  a table without a header no longer fail with ``StopIteration``.
  By :user:`LuisFigueroaG`, :issue:`834`.

* Return an empty table from ``transpose()`` when the table has no header,
  instead of failing with ``RuntimeError: generator raised StopIteration``.
  By :user:`LuisFigueroaG`, :issue:`837`.

Version 1.7.33
~~~~~~~~~~~~~~

* Included in the CI workflows the ``1.7.x`` maintenance branch that will be
  used to support the legacy code for Python 2.7 users.
  Development continues on the ``master`` branch.
  By :user:`juarezr`, :issue:`830`.

* Select extreme rows within existing key groups in ``groupselectmin()``
  and ``groupselectmax()`` with ``presorted=True``, so each key produces
  only one row, including callable keys. This path sorts each group's
  values separately and requires a repeatable input table for multiple
  passes; group sorts are not cached between passes.
  By :user:`FFspiky`, :issue:`838`.

* Use the same mixed-type ordering as ``sort()`` in ``issorted()`` when no
  key is specified, including treating missing cells as ``None``.
  By :user:`FFspiky`, :issue:`826`.

* Retain iterator headers in ``setheader()`` across repeated and interleaved
  passes.
  By :user:`IlyaKhalafi`, :issue:`824`.

* Add ``clampvalues()`` to limit the values of a field to an inclusive
  ``low``/``high`` range, passing ``None`` through unchanged.
  By :user:`UdayPate`, :issue:`692`.

* Remove the selected columns in ``cutout()`` when using negative field
  indexes, including when called by ``unjoin()`` with an explicit key.
  Raise ``FieldSelectionError`` for indexes outside the header.
  By :user:`yuxino`, :issue:`813`.

* Accept a tuple or list of fields passed as a single argument to
  ``valuecounter()`` and ``valuecounts()``, counting the same compound key
  as unpacking it with ``*``, like ``values()`` already does. It used to
  raise a ``FieldSelectionError``.
  By :user:`rahul05ranjan`, :issue:`641`.

* Keep row values aligned with the header in ``movefield()`` when field
  names repeat or only differ in type (e.g. ``1`` and ``'1'``), and accept a
  field index as the field to move, with a negative one counting from the
  end. Previously a repeated name dropped a column and a type clash moved the
  wrong values.
  By :user:`Kernel-Hunter`, :issue:`820`.

Version 1.7.32
~~~~~~~~~~~~~~

* Clear existing merged cells when replacing a named sheet with ``toxlsx()``
  so the saved workbook retains every value in the replacement table.
  By :user:`IlyaKhalafi`, :issue:`815`.

* Use PETL's mixed-type ordering for pivot categories, including missing
  values, instead of raising when category types cannot be directly compared.
  Collect all values for each category before aggregation, even when distinct
  categories compare as ordering ties.
  By :user:`anishpentyala`, :issue:`811`.

* Preserve explicit iterator headers across repeated passes in ``fromtext()``.
  By :user:`IlyaKhalafi`, :issue:`809`.

* Use PETL's mixed-type ordering for variable names discovered by
  ``recast()``, allowing tables with mixed-type headers to be melted and
  recast without a comparison error.
  By :user:`wynneyin`, :issue:`807`.

* Compare custom missing values by equality in ``coalesce()`` so equal but
  distinct values fall back to the next field or the configured default.
  Preserve identity-based markers and array-valued cells whose comparisons
  have no scalar truth value.
  By :user:`wynneyin`, :issue:`806`.

* Fill every column by position when ``filldown()`` has no explicit field
  selectors, including columns with integer or mixed-type headers.
  By :user:`wynneyin`, :issue:`805`.

* Treat a missing (``None``) value as missing data in ``split()`` and as an
  empty sequence in ``unpack()``, filling the new fields with missing values
  instead of raising ``TypeError``.
  By :user:`rahul05ranjan`.

* Close remote gzip and bz2 responses after reading or an error.
  By :user:`IlyaKhalafi`, :issue:`803`.

* Give each ``randomtable()`` iterator an independent random generator so
  interleaved iterations and unrelated random calls preserve seeded output
  without changing Python's global random state.
  By :user:`akashmalbari`, :issue:`799`.

* Keep headers aligned with row values when ``unpack()`` selects a duplicate
  field name by index.
  By :user:`HocVoNgThai`, :issue:`793`.
  
* Preserve explicit iterator headers across rows and repeated passes in
  ``fromdicts()`` and ``fromjson()`` without consuming headers until the first
  iteration.
  By :user:`IlyaKhalafi`, :issue:`794`.

* Preserve existing data when appending to a preloaded ``MemorySource``,
  even after a partial read.

* Exclude negatively selected fields from the inferred keys or variables
  in ``melt()``.
  By :user:`IlyaKhalafi`, :issue:`786`.

* Avoid repeating right-hand key columns when join keys use negative indexes.
  By :user:`IlyaKhalafi`, :issue:`790`.

* Keep the header and data aligned when ``unpack()`` selects a field by a negative index.
  By :user:`IlyaKhalafi`, :issue:`781`.

* Preserve header alignment when ``split()`` selects a duplicate field by index.
  By :user:`IlyaKhalafi`, :issue:`779`.

* Normalize negative field indexes in ``split()`` and ``splitdown()`` so
  output rows replace or remove the selected cell correctly.
  By :user:`IlyaKhalafi`, :issue:`777`.

* Accept field indexes and single-field lists as the key in
  ``mergeduplicates()`` and ``merge()``. An integer key raised ``TypeError``,
  a one-item list split each key value into characters, and a list of
  indexes repeated the key columns. Negative indexes count from the end of
  the header, and in ``merge()`` indexes refer to the combined header.
  By :user:`LuisFigueroaG`, :issue:`774`.

Version 1.7.31
~~~~~~~~~~~~~~

* Refresh nine related-work links using project sites, source repositories,
  author pages, and clearly labelled research/book references.
  By :user:`ub3dqy`, :issue:`616`.

* Close the table with a bottom border when ``look()`` uses the default grid
  style on a table without data rows, as the simple style already does, so
  the output is a valid reStructuredText grid table.
  By :user:`LuisFigueroaG`, :issue:`761`.

* Accept a field index in ``capture()``, as in ``split()``, instead of
  raising ``ValueError`` while building the header when the original field
  is not kept. Negative indexes count from the end of the header.
  By :user:`LuisFigueroaG`, :issue:`763`.

* Pass whole rows to simple aggregation functions when both ``key`` and
  ``value`` are ``None``, instead of raising ``FieldSelectionError``.
  By :user:`umtong`, :issue:`770`.

* Close ZIP member streams before their archives in ``ZipSource``, allowing
  exports such as ``tocsv()`` to finish and releasing retained reader handles
  after normal or interrupted context exits.
  By :user:`chivector`, :issue:`773`.
  
* Ignore values beyond the header in ``columns()`` and ``facetcolumns()``
  even when ``missing`` matches a field name or is unhashable. This avoids
  appending extra values to a column or raising ``TypeError`` on long rows.
  By :user:`akashmalbari`, :issue:`771`.

* Allow importing ``petl`` when a standard stream's binary buffer has been
  detached, which raises ``ValueError`` on Python 3.15.1. Continue trying
  the existing fallbacks for both standard input and standard output.
  By :user:`KennyMcSimpson`, :issue:`768`.

* Close XLSX workbooks when iteration ends early or raises an exception.
  By :user:` nawaaaaaAaar`, :issue:`766`.

* Refresh OpenRefine's name and links in related work.
  By :user:` tongwentao`, :issue:`764`.

* CI: Fix failing tests on Ubuntu 26.04.
  By :user:` tongwentao`, :issue:`764`.

* Add opt-in ``escape=True`` to ``toxml()`` for literal XML values and header text.
  By :user:`IlyaKhalafi`, :issue:`755`.

* Honor ``reverse=True`` in ``sortheader()``, which was ignored, so the
  columns are ordered with the header sorted in descending order.
  By :user:`LuisFigueroaG`, :issue:`762`.

* Return an empty list from ``intervaljoinvalues()`` with ``lkey`` and
  ``rkey`` for left rows whose key is not in the right table, as for rows
  with no overlapping intervals, instead of raising ``KeyError``.
  By :user:`LuisFigueroaG`, :issue:`760`.

* Convert HTML header values to text before truncation in ``tohtml()``
  and ``teehtml()``, avoiding errors for non-string headers.
  By :user:`IlyaKhalafi`, :issue:`756`.

* Add ``distinctvalues()`` to collect unique field values in their
  original table order, including compound field selections.
  By :user:`IlyaKhalafi`, :issue:`147`.

* Keep the header when ``toavro()`` writes a table without data rows and no
  ``schema`` is given. Every field is written as a nullable string, instead
  of an Avro file with no fields that reads back with an empty header.
  By :user:`LuisFigueroaG`, :issue:`754`.

* Close database load cursors created by petl when truncation, insertion
  or input iteration fails.
  By :user:`IlyaKhalafi`, :issue:`753`.

* Return zero count and frequency from ``valuecount()`` on a table without
  data rows, instead of raising ``ZeroDivisionError``.
  By :user:`IlyaKhalafi`, :issue:`752`.
  
* Return tuple rows from Whoosh indexes with zero or one stored field,
  including document number and search score columns.
  By :user:`IlyaKhalafi`, :issue:`751`.

* Return an empty array from ``toarray()`` and ``torecarray()`` on a table
  without data rows when no ``dtype`` is given, instead of raising
  ``IndexError``. The fields keep the table header and use the ``object``
  type, as there are no values to infer a type from.
  By :user:`LuisFigueroaG`, :issue:`746`.

* Propagate process-control exceptions such as ``KeyboardInterrupt`` and
  ``SystemExit`` from parsers used by ``parsecounter()`` and ``parsecounts()``,
  instead of treating them as ordinary data parsing failures.
  By :user:`jadenfix`, :issue:`747`.

Version 1.7.30
~~~~~~~~~~~~~~

* Return the original value from ``boolparser(strict=False)`` when it can't
  be parsed, as documented, instead of a stripped and lowercased copy.
  By :user:`LuisFigueroaG`, :issue:`745`.

* Accept a single list or tuple of fields in ``cutout()``, as in ``cut()``.
  By :user:`akashmalbari`, :issue:`744`.
  
* Return ``True`` from ``issorted()`` on a table without data rows, instead
  of raising ``StopIteration``.
  By :user:`LuisFigueroaG`, :issue:`743`.

Version 1.7.29
~~~~~~~~~~~~~~

* Reuse the sorted rows and discovered fields when a ``recast()`` view is
  read again. Copy row fields before sorting to keep the cache stable when
  source rows are edited in place. See :issue:`369`.

* Write the demo file in the ``fromcsv()`` docstring with ``newline=''``, so
  the example round-trips on Windows instead of inserting an empty row after
  every record.
  By :user:`lizerui1608-dev`, :issue:`734`.

* Allow importing ``petl`` on Python builds without the ``bz2`` module.
  Reading or writing ``.bz2`` files then raises an ``ImportError`` explaining
  that ``bz2`` is not available.
  By :user:`LuisFigueroaG`, :issue:`415`.

* Apply JSON decoder options in ``fromjson(..., lines=True)`` during header
  discovery and row parsing, including custom decoders and numeric parsers.
  Reuse the first decoded record for header discovery and row output so
  stateful decoder callbacks do not process it twice within one iteration.
  By :user:`sunlishuo25`.

* Add ``skiplast()`` to remove trailing rows, such as file footers, in one
  pass with bounded buffering. By :user:`natesute`, closes :issue:`216`.
  
* Update the contributor guide to use pytest and the configured Tox
  test, doctest and documentation environments.
  By :user:`ryanduguid`, :issue:`737`.

* Fix ``selectusingcontext()`` raising ``RuntimeError`` on a table that has
  a header but no data rows. The header is now returned unchanged.
  By :user:`raashish1601`.

* Add ``tomarkdown()`` to write a table as a Markdown pipe table.
  By :user:`LuisFigueroaG`, :issue:`418`.

* Fix ``progress()`` and ``log_progress()`` raising ``UnboundLocalError``
  when the table yields no rows at all, e.g. when reading an empty CSV file.
  By :user:`raashish1601`.

* Document how to sort by several fields in different directions with
  ``sort()``, by chaining stable sorts starting with the last field.
  By :user:`LuisFigueroaG`, :issue:`375`.

* Return the header with the count field from ``distinct(..., count=...)``
  on a table without data rows, instead of raising a ``TypeError``.
  By :user:`NotAFlightRisk`.

Version 1.7.28
~~~~~~~~~~~~~~

* Preserve group keys in multiple aggregations when the key selector is a
  one-item list or tuple, matching simple aggregation. This avoids splitting
  iterable key values into extra columns or raising errors for scalar values.

* Preserve missing-cell positions when displaying short rows with
  ``see()``, including duplicate and numeric-looking field names.
  By :user:`rastagan-git`, :issue:`726`.

* Expand the configuration reference with inspection, sorting and error
  handling defaults, argument precedence and executable examples.
  By :user:`rastagan-git`, :issue:`725`, closes :issue:`390`.

* Return row-oriented data from ``fromxlsx()`` for single-cell, whole-row
  and whole-column ranges, in both normal and read-only mode. Reject ranges
  containing row zero rather than treating zero as an unspecified bound.
  By :user:`rastagan-git`, :issue:`724`.

* Add ``standardize()`` to scale numeric fields to a mean of 0 and a standard
  deviation of 1. Based on the contribution by :user:`CharveeSaraiya` in
  :issue:`690`.
  By :user:`akashmalbari`, :issue:`730`.

Version 1.7.27
~~~~~~~~~~~~~~

* Preserve integer values in ``fromdataframe()`` when pandas tables contain
  both integer and floating-point columns, avoiding precision loss for large
  integers. Index inclusion and empty-table behavior are unchanged.
  By :user:`rastagan-git`, :issue:`720`.

* Add callable support to setheader
  By :user:`akashmalbari`, :issue:`721`.

Version 1.7.26
~~~~~~~~~~~~~~

* Support SQLAlchemy 2 database operations
  By :user:`umd0730`, :issue:`719`.

* Preserve tuple values when formatting ``DuplicateKeyError`` and
  ``FieldSelectionError`` messages, including compound duplicate keys and
  invalid tuple field selectors. See :issue:`641`.
  By :user:`umd0730`, :issue:`718`.

* Preserve discovered columns and values with ``sample=1`` in ``fromdicts()``
  and JSON array input. Empty samples no longer raise ``RuntimeError``.
  By :user:`umd0730`, :issue:`717`.

* Read empty JSON lines files as empty tables instead of raising
  ``RuntimeError`` when discovering the header.
  By :user:`umd0730`, :issue:`716`.

* Correct csvkit's PyPI link in related work
  By :user:`codeofwxz`, :issue:`715`.

* Clarify that ``valuecounter()`` accepts multiple fields as positional
  arguments, with examples of mixed names/indexes and tuple unpacking. See :issue:`641`.
  By :user:`be-student`, :issue:`714`.

* Raise ``ArgumentError`` for invalid ``recast()`` fields, including under
  Python optimization, instead of relying on assertions. See :issue:`297`.
  By :user:`umd0730`, :issue:`712`.

* docs: demonstrate row field-name and index access in convert.
  By :user:`be-student`, :issue:`711`.


Version 1.7.25
~~~~~~~~~~~~~~

* docs: demonstrate field-name and index access in row-aware conversions,
  including column names containing spaces.
  By :user:`be-student`, :issue:`671`.
* chore: improve CI/CD workflows, update documentation
  By :user:`juarezr`, :issue:`709`.
* feat: add truncate argument to todb function
  By :user:`ChrisJr404`, :issue:`669`.

Version 1.7.24
~~~~~~~~~~~~~~

* fix: Fix avro decimal precision and scale inferred from Decimal values
  By :user:`gaoflow`, :issue:`706`.

Version 1.7.23
~~~~~~~~~~~~~~

* fix: Fix cache/complement/index/skip attributes shadowing Table methods
  By :user:`gaoflow`, :issue:`705`.

Version 1.7.22
~~~~~~~~~~~~~~

* fix: Fix header instance attribute shadowing Table.header across views
  By :user:`gaoflow`, :issue:`704`.

Version 1.7.21
~~~~~~~~~~~~~~

* fix: Fix filldown RuntimeError on header-only tables
  By :user:`sarathfrancis90`, :issue:`698`.
* fix: Fix DictsView.dicts instance attr shadowing Table.dicts method
  By :user:`gaoflow`, :issue:`697`.

Version 1.7.20
~~~~~~~~~~~~~~

* Fix filldown RuntimeError on header-only tables
  By :user:`sarathfrancis90`, :issue:`698`.
* feat: modernize python dependencies in CI
  By :user:`juarezr`, :issue:`702`.

Version 1.7.19
~~~~~~~~~~~~~~

* Add drop=if_exists support to todb
  By :user:`akashmalbari`, :issue:`695`.

Version 1.7.18
~~~~~~~~~~~~~~

* Fix tojson() output for stdin-backed CSV input
  By :user:`akashmalbari`, :issue:`693`.
* feat: add argument ownsb to fromdb function
  By :user:`juarezr`, :issue:`694`.

Version 1.7.17
~~~~~~~~~~~~~~

* ci: added readthedocs settings file
  By :user:`juarezr`, :issue:`677`.

* build and publish a wheel
  By :user:`dimbleby`, :issue:`679`.

* Added ability to infer JSON column type into db_create.py 
  By :user:`muhammadbadar1998`, :issue:`682`.

* fix: mitigate code injection related in #672
  By :user:`juarezr`, :issue:`681`.

* Add ``drop='if_exists'`` support to :func:`petl.io.db.todb`.
  :issue:`666`.

Version 1.7.16
~~~~~~~~~~~~~~

* CI: added jobs for testing petl with python 3.13 and macos-13 on Intel platform
  By :user:`juarezr`, :issue:`675`.

* CI: workaround for actions/setup-python as Github removed support for python 3.7
  By :user:`juarezr`, :issue:`675`.

* Fix: Joining tables with uneven rows gives wrong result.
  By :user:`MichalKarol`.

Version 1.7.15
~~~~~~~~~~~~~~

* Add unit tests for randomtable, dummytable, and their supporting functions and classes.
  By :user:`bmos`, :issue:`657`.

* Fix: DeprecationWarning: Seeding based on hashing is deprecated since Python 3.9 and will be removed in a subsequent version.
  By :user:`bmos`, :issue:`657`.

Version 1.7.14
~~~~~~~~~~~~~~

* Enhancement: Fix other functions to conform with PEP 479
  By :user:`augustomen`, :issue:`645`.

* CI: fix build as SQLAlchemy 2 is not supported yet
  By :user:`juarezr`, :issue:`635`.

* CI: workaround for actions/setup-python#672 as Github removed python 2.7 and 3.6
  By :user:`juarezr`, :issue:`649`.

* CI: Gh actions upgrade
  By :user:`juarezr`, :issue:`639`.

Version 1.7.13
~~~~~~~~~~~~~~

* Fix in case a custom protocol was registered in fsspec
  By :user:`timheb`, :issue:`647`.

Version 1.7.12
~~~~~~~~~~~~~~

* Fix: calling functions to*() should output by default to stdout
  By :user:`juarezr`, :issue:`632`.

* Add python3.11 for the build and testing
  By :user:`juarezr`, :issue:`635`.

* Add support for writing to JSONL files
  By :user:`mzaeemz`, :issue:`524`.

Version 1.7.11
~~~~~~~~~~~~~~

* Fix generator support in fromdicts to use file cache
  By :user:`arturponinski`, :issue:`625`.

Version 1.7.10
~~~~~~~~~~~~~~

* Fix fromtsv() to pass on header argument
  By :user:`jfitzell`, :issue:`622`.

Version 1.7.9
~~~~~~~~~~~~~

* Feature: Add improved support for working with Google Sheets 
  By :user:`juarezr`, :issue:`615`.

* Maintanance: Improve test helpers testing
  By :user:`juarezr`, :issue:`614`.

Version 1.7.8
~~~~~~~~~~~~~

* Fix iterrowslice() to conform with PEP 479
  By :user:`arturponinski`, :issue:`575`.

* Cleanup and unclutter old and unused files in repository
  By :user:`juarezr`, :issue:`606`.

* Add tohtml with css styles test case
  By :user:`juarezr`, :issue:`609`.

* Fix sortheader() to not overwrite data for duplicate column names
  By :user:`arturponinski`, :issue:`392`.

* Add NotImplementedError to IterContainer's __iter__
  By :user:`arturponinski`, :issue:`483`.

* Add casting of headers to strings in toxlsx and appendxlsx
  By :user:`arturponinski`, :issue:`530`.

* Fix sorting of rows with different length
  By :user:`arturponinski`, :issue:`385`.

Version 1.7.7
~~~~~~~~~~~~~

* New pull request template. No python changes.
  By :user:`juarezr`, :issue:`594`.

Version 1.7.6
~~~~~~~~~~~~~

* Fix convertall does not work when table header has non-string elements
  By :user:`dnicolodi`, :issue:`579`.

* Fix todataframe() to do not iterate the table multiple times
  By :user:`dnicolodi`, :issue:`578`.

* Fix broken aggregate when supplying single key
  By :user:`MalayGoel`, :issue:`552`.

* Migrated to pytest
  By :user:`arturponinski`, :issue:`584`.

* Testing python 3.10 on Github Actions. No python changes.
  By :user:`juarezr`, :issue:`591`.

* codacity: upgrade to latest/main github action version. No python changes.
  By :user:`juarezr`, :issue:`585`.

* Publish releases to PyPI with Github Actions. No python changes.
  By :user:`juarezr`, :issue:`593`.

Version 1.7.5
~~~~~~~~~~~~~

* Added Decimal to numeric types
  By :user:`blas`, :issue:`573`.

* Add support for ignore_workbook_corruption parameter in xls
  By :user:`arturponinski`, :issue:`572`.

* Add support for generators in the petl.fromdicts
  By :user:`arturponinski`, :issue:`570`.

* Add function to support fromdb, todb, appenddb via clickhouse_driver
  By :user:`superjcd`, :issue:`566`.

* Fix fromdicts(...).header() raising TypeError
  By :user:`romainernandez`, :issue:`555`.

Version 1.7.4
~~~~~~~~~~~~~

* Use python 3.6 instead of 2.7 for deploy on travis-ci. No python changes.
  By :user:`juarezr`, :issue:`550`.

Version 1.7.3
~~~~~~~~~~~~~

* Fixed SQLAlchemy 1.4 removed the Engine.contextual_connect method
  By :user:`juarezr`, :issue:`545`.

* How to use convert with custom function and reference row
  By :user:`javidy`, :issue:`542`.

Version 1.7.2
~~~~~~~~~~~~~

* Allow aggregation over the entire table (without a key)
  By :user:`bmaggard`, :issue:`541`.

* Allow specifying output field name for simple aggregation
  By :user:`bmaggard`, :issue:`370`.

* Bumped version of package dependency on lxml from 4.4.0 to 4.6.2
  By :user:`juarezr`, :issue:`536`.

Version 1.7.1
~~~~~~~~~~~~~

* Fixing conda packaging failures.
  By :user:`juarezr`, :issue:`534`.


Version 1.7.0
~~~~~~~~~~~~~

* Added `toxml()` as convenience wrapper over `totext()`.
  By :user:`juarezr`, :issue:`529`.

* Document behavior of multi-field convert-with-row.
  By :user:`chrullrich`, :issue:`532`.

* Allow user defined sources from fsspec for :ref:`remote I/O <io_remotes>`.
  By :user:`juarezr`, :issue:`533`.


Version 1.6.8
~~~~~~~~~~~~~

* Allow using a custom/restricted xml parser in `fromxml()`.
  By :user:`juarezr`, :issue:`527`.


Version 1.6.7
~~~~~~~~~~~~~

* Reduced memory footprint for JSONL files, huge improvement.
  By :user:`fahadsiddiqui`, :issue:`522`.


Version 1.6.6
~~~~~~~~~~~~~

* Added python version 3.8 and 3.9 to tox.ini for using in newer distros.
  By :user:`juarezr`, :issue:`517`.

* Fixed compatibility with python3.8 in `petl.timings.clock()`.
  By :user:`juarezr`, :issue:`484`.

* Added json lines support in `fromjson()`. 
  By :user:`fahadsiddiqui`, :issue:`521`.


Version 1.6.5
~~~~~~~~~~~~~

* Fixed `fromxlsx()` with read_only crashes.
  By :user:`juarezr`, :issue:`514`.


Version 1.6.4
~~~~~~~~~~~~~

* Fixed exception when writing to S3 with ``fsspec`` ``auto_mkdir=True``.
  By :user:`juarezr`, :issue:`512`.


Version 1.6.3
~~~~~~~~~~~~~

* Allowed reading and writing Excel files in remote sources.
  By :user:`juarezr`, :issue:`506`.

* Allow `toxlsx()` to add or replace a worksheet. 
  By :user:`churlrich`, :issue:`502`.

* Improved avro: improve message on schema or data mismatch. 
  By :user:`juarezr`, :issue:`507`.

* Fixed build for failed test case. By :user:`juarezr`, :issue:`508`.


Version 1.6.2
~~~~~~~~~~~~~

* Fixed boolean type detection in toavro(). By :user:`juarezr`, :issue:`504`.

* Fix unavoidable warning if fsspec is installed but some optional package is
  not installed.
  By :user:`juarezr`, :issue:`503`.


Version 1.6.1
~~~~~~~~~~~~~

* Added `extras_require` for the `petl` pip package.
  By :user:`juarezr`, :issue:`501`.

* Fix unavoidable warning if fsspec is not installed.
  By :user:`juarezr`, :issue:`500`.


Version 1.6.0
~~~~~~~~~~~~~

* Added class :class:`petl.io.remotes.RemoteSource` using package **fsspec**
  for reading and writing files in remote servers by using the protocol in the
  url for selecting the implementation.
  By :user:`juarezr`, :issue:`494`.

* Removed classes :class:`petl.io.source.s3.S3Source` as it's handled by fsspec
  By :user:`juarezr`, :issue:`494`.

* Removed classes :class:`petl.io.codec.xz.XZCodec`, :class:`petl.io.codec.xz.LZ4Codec`
  and :class:`petl.io.codec.zstd.ZstandardCodec` as it's handled by fsspec.
  By :user:`juarezr`, :issue:`494`.

* Fix bug in connection to a JDBC database using jaydebeapi.
  By :user:`miguelosana`, :issue:`497`.


Version 1.5.0
~~~~~~~~~~~~~

* Added functions :func:`petl.io.sources.register_reader` and
  :func:`petl.io.sources.register_writer` for registering custom source helpers for
  hanlding I/O from remote protocols.
  By :user:`juarezr`, :issue:`491`.

* Added function :func:`petl.io.sources.register_codec` for registering custom
  helpers for compressing and decompressing files with other algorithms.
  By :user:`juarezr`, :issue:`491`.

* Added classes :class:`petl.io.codec.xz.XZCodec`, :class:`petl.io.codec.xz.LZ4Codec`
  and :class:`petl.io.codec.zstd.ZstandardCodec` for compressing files with `XZ` and
  the "state of art"  `LZ4` and `Zstandard` algorithms.
  By :user:`juarezr`, :issue:`491`.

* Added classes :class:`petl.io.source.s3.S3Source` and
  :class:`petl.io.source.smb.SMBSource` reading and writing files to remote
  servers using int url the protocols `s3://` and `smb://`.
  By :user:`juarezr`, :issue:`491`.


Version 1.4.0
~~~~~~~~~~~~~

* Added functions :func:`petl.io.avro.fromavro`, :func:`petl.io.avro.toavro`,
  and :func:`petl.io.avro.appendavro` for reading and writing to 
  `Apache Avro <https://avro.apache.org/docs/current/spec.html>` files. Avro
  generally is faster and safer than text formats like Json, XML or CSV.
  By :user:`juarezr`, :issue:`490`.


Version 1.3.0
~~~~~~~~~~~~~

.. note::
    The parameters to the :func:`petl.io.xlsx.fromxlsx` function have changed
    in this release. The parameters ``row_offset`` and ``col_offset`` are no longer
    supported. Please use ``min_row``, ``min_col``, ``max_row`` and ``max_col`` instead.

* A new configuration option `failonerror` has been added to the :mod:`petl.config` 
  module. This option affects various transformation functions including 
  :func:`petl.transform.conversions.convert`, :func:`petl.transform.maps.fieldmap`, 
  :func:`petl.transform.maps.rowmap` and :func:`petl.transform.maps.rowmapmany`. 
  The option can have values `True` (raise any exceptions encountered during conversion), 
  `False` (silently use a given `errorvalue` if any exceptions arise during conversion) or 
  `"inline"` (use any exceptions as the output value). The default value is `False` which 
  maintains compatibility with previous releases. By :user:`bmaggard`, :issue:`460`, 
  :issue:`406`, :issue:`365`.
  
* A new function :func:`petl.util.timing.log_progress` has been added, which behaves
  in a similar way to :func:`petl.util.timing.progress` but writes to a Python logger.
  By :user:`dusktreader`, :issue:`408`, :issue:`407`.

* Added new function :func:`petl.transform.regex.splitdown` for splitting a value into
  multiple rows. By :user:`John-Dennert`, :issue:`430`, :issue:`386`.

* Added new function :func:`petl.transform.basics.addfields` to add multiple new fields
  at a time. By :user:`mjumbewu`, :issue:`417`.

* Pass through keyword arguments to :func:`xlrd.open_workbook`. By :user:`gjunqueira`,
  :issue:`470`, :issue:`473`.

* Added new function :func:`petl.io.xlsx.appendxlsx`. By :user:`victormpa` and :user:`alimanfoo`,
  :issue:`424`, :issue:`475`.

* Fixes for upstream API changes in openpyxl and intervaltree modules. N.B., the arguments
  to :func:`petl.io.xlsx.fromxlsx` have changed for specifying row and column offsets
  to match openpyxl. (:issue:`472` - :user:`alimanfoo`).
  
* Exposed `read_only` argument in :func:`petl.io.xlsx.fromxlsx` and set default to 
  False to prevent truncation of files created by LibreOffice. By :user:`mbelmadani`, 
  :issue:`457`.

* Added support for reading from remote sources with gzip or bz2 compression 
  (:issue:`463` - :user:`H-Max`).

* The function :func:`petl.transform.dedup.distinct` has been fixed for the case
  where ``None`` values appear in the table. By :user:`bmaggard`, :issue:`414`,
  :issue:`412`.
  
* Changed keyed sorts so that comparisons are only by keys. By :user:`DiegoEPaez`, 
  :issue:`466`.

* Documentation improvements by :user:`gamesbook` (:issue:`458`).


Version 1.2.0
~~~~~~~~~~~~~

Please note that this version drops support for Python 2.6 (:issue:`443`,
:issue:`444` - :user:`hugovk`).

* Function :func:`petl.transform.basics.addrownumbers` now supports a "field"
  argument to allow specifying the name of the new field to be added
  (:issue:`366`, :issue:`367` - :user:`thatneat`).
* Fix to :func:`petl.io.xlsx.fromxslx` to ensure that the underlying workbook is
  closed after iteration is complete (:issue:`387` - :user:`mattkatz`).
* Resolve compatibility issues with newer versions of openpyxl
  (:issue:`393`, :issue:`394` - :user:`henryrizzi`).
* Fix deprecation warnings from openpyxl (:issue:`447`, :issue:`445` -
  :user:`scardine`; :issue:`449` - :user:`alimanfoo`).
* Changed exceptions to use standard exception classes instead of ArgumentError
  (:issue:`396` - :user:`bmaggard`).
* Add support for non-numeric quoting in CSV files (:issue:`377`, :issue:`378`
  - :user:`vilos`).
* Fix bug in handling of mode in MemorySource (:issue:`403` - :user:`bmaggard`).
* Added a get() method to the Record class (:issue:`401`, :issue:`402` -
  :user:`dusktreader`).
* Added ability to make constraints optional, i.e., support validation on
  optional fields (:issue:`399`, :issue:`400` - :user:`dusktreader`).
* Added support for CSV files without a header row (:issue:`421` -
  :user:`LupusUmbrae`).
* Documentation fixes (:issue:`379` - :user:`DeanWay`; :issue:`381` -
  :user:`PabloCastellano`).

Version 1.1.0
~~~~~~~~~~~~~

* Fixed :func:`petl.transform.reshape.melt` to work with non-string key
  argument (`#209 <https://github.com/petl-developers/petl/issues/209>`_).
* Added example to docstring of :func:`petl.transform.dedup.conflicts` to
  illustrate how to analyse the source of conflicts when rows are merged from
  multiple tables
  (`#256 <https://github.com/petl-developers/petl/issues/256>`_).
* Added functions for working with bcolz ctables, see :mod:`petl.io.bcolz`
  (`#310 <https://github.com/petl-developers/petl/issues/310>`_).
* Added :func:`petl.io.base.fromcolumns`
  (`#316 <https://github.com/petl-developers/petl/issues/316>`_).
* Added :func:`petl.transform.reductions.groupselectlast`.
  (`#319 <https://github.com/petl-developers/petl/issues/319>`_).
* Added example in docstring for :class:`petl.io.sources.MemorySource`
  (`#323 <https://github.com/petl-developers/petl/issues/323>`_).
* Added function :func:`petl.transform.basics.stack` as a simpler
  alternative to :func:`petl.transform.basics.cat`. Also behaviour of
  :func:`petl.transform.basics.cat` has changed for tables where the header
  row contains duplicate fields. This was part of addressing a bug in
  :func:`petl.transform.basics.addfield` for tables where the header
  contains duplicate fields
  (`#327 <https://github.com/petl-developers/petl/issues/327>`_).
* Change in behaviour of :func:`petl.io.json.fromdicts` to preserve
  ordering of keys if ordered dicts are used. Also added
  :func:`petl.transform.headers.sortheader` to deal with unordered
  cases
  (`#332 <https://github.com/petl-developers/petl/issues/332>`_).
* Added keyword `strict` to functions in the :mod:`petl.transform.setops`
  module to enable users to enforce strict set-like behaviour if desired
  (`#333 <https://github.com/petl-developers/petl/issues/333>`_).
* Added `epilogue` argument to :func:`petl.util.vis.display` to enable further
  customisation of content of table display in Jupyter notebooks
  (`#337 <https://github.com/petl-developers/petl/issues/337>`_).
* Added :func:`petl.transform.selects.biselect` as a convenience for
  obtaining two tables, one with rows matching a condition, the other with
  rows not matching the condition
  (`#339 <https://github.com/petl-developers/petl/issues/339>`_).
* Changed :func:`petl.io.json.fromdicts` to avoid making two passes through
  the data
  (`#341 <https://github.com/petl-developers/petl/issues/341>`_).
* Changed :func:`petl.transform.basics.addfieldusingcontext` to enable
  running calculations
  (`#343 <https://github.com/petl-developers/petl/issues/343>`_).
* Fix behaviour of join functions when tables have no non-key fields
  (`#345 <https://github.com/petl-developers/petl/issues/345>`_).
* Fix incorrect default value for 'errors' argument when using codec module
  (`#347 <https://github.com/petl-developers/petl/issues/347>`_).
* Added some documentation on how to write extension classes, see :doc:`intro`
  (`#349 <https://github.com/petl-developers/petl/issues/349>`_).
* Fix issue with unicode field names
  (`#350 <https://github.com/petl-developers/petl/issues/350>`_).

Version 1.0
~~~~~~~~~~~

Version 1.0 is a new major release of :mod:`petl`. The main purpose of
version 1.0 is to introduce support for Python 3.4, in addition to the
existing support for Python 2.6 and 2.7. Much of the functionality
available in :mod:`petl` versions 0.x has remained unchanged in
version 1.0, and most existing code that uses :mod:`petl` should work
unchanged with version 1.0 or with minor changes. However there have
been a number of API changes, and some functionality has been migrated
from the `petlx`_ package, described below.

If you have any questions about migrating to version 1.0 or find any
problems or issues please email python-etl@googlegroups.com.

.. rubric:: Text file encoding

Version 1.0 unifies the API for working with ASCII and non-ASCII
encoded text files, including CSV and HTML.

The following functions now accept an 'encoding' argument, which
defaults to the value of ``locale.getpreferredencoding()`` (usually
'utf-8'): `fromcsv`, `tocsv`, `appendcsv`, `teecsv`, `fromtsv`,
`totsv`, `appendtsv`, `teetsv`, `fromtext`, `totext`, `appendtext`,
`tohtml`, `teehtml`.

The following functions have been removed as they are now redundant:
`fromucsv`, `toucsv`, `appenducsv`, `teeucsv`, `fromutsv`, `toutsv`,
`appendutsv`, `teeutsv`, `fromutext`, `toutext`, `appendutext`,
`touhtml`, `teeuhtml`.

To migrate code, in most cases it should be possible to simply replace
'fromucsv' with 'fromcsv', etc.

.. rubric:: `pelt.fluent` and `petl.interactive`

The functionality previously available through the `petl.fluent` and
`petl.interactive` modules is now available through the root petl
module.

This means two things.

First, is is now possible to use either functional or fluent (i.e.,
object-oriented) styles of programming with the root :mod:`petl`
module, as described in introductory section on
:ref:`intro_programming_styles`.

Second, the default representation of table objects uses the
:func:`petl.util.vis.look` function, so you can simply return a table
from the prompt to inspect it, as described in the introductory
section on :ref:`intro_interactive_use`.

The `petl.fluent` and `petl.interactive` modules have been removed as
they are now redundant.

To migrate code, it should be possible to simply replace "import
petl.fluent as etl" or "import petl.interactive as etl" with "import
petl as etl".

Note that the automatic caching behaviour of the `petl.interactive`
module has **not** been retained. If you want to enable caching
behaviour for a particular table, make an explicit call to the
:func:`petl.util.materialise.cache` function. See also
:ref:`intro_caching`.

.. rubric:: IPython notebook integration

In version 1.0 :mod:`petl` table container objects implement
`_repr_html_()` so can be returned from a cell in an IPython notebook
and will automatically format as an HTML table.

Also, the :func:`petl.util.vis.display` and
:func:`petl.util.vis.displayall` functions have been migrated across
from the `petlx.ipython` package. If you are working within the
IPython notebook these functions give greater control over how tables
are rendered. For some examples, see:

  http://nbviewer.ipython.org/github/petl-developers/petl/blob/v1.0/repr_html.ipynb

.. rubric:: Database extract/load functions

The :func:`petl.io.db.todb` function now supports automatic table
creation, inferring a schema from data in the table to be loaded. This
functionality has been migrated across from the `petlx`_ package, and
requires `SQLAlchemy <http://www.sqlalchemy.org/>`_ to be installed.

The functions `fromsqlite3`, `tosqlite3` and `appendsqlite3` have been
removed as they duplicate functionality available from the existing
functions :func:`petl.io.db.fromdb`, :func:`petl.io.db.todb` and
:func:`petl.io.db.appenddb`. These existing functions have been
modified so that if a string is provided as the `dbo` argument it is
interpreted as the name of an :mod:`sqlite3` file. It should be
possible to migrate code by simply replacing 'fromsqlite3' with
'fromdb', etc.

.. rubric:: Other functions removed or renamed

The following functions have been removed because they are overly
complicated and/or hardly ever used. If you use any of these functions
and would like to see them re-instated then please email
python-etl@googlegroups.com: `rangefacet`, `rangerowreduce`,
`rangeaggregate`, `rangecounts`, `multirangeaggregate`, `lenstats`.

The following functions were marked as deprecated in petl 0.x and have
been removed in version 1.0: `dataslice` (use `data` instead),
`fieldconvert` (use `convert` instead), `fieldselect` (use `select` instead),
`parsenumber` (use `numparser` instead), `recordmap` (use `rowmap` instead),
`recordmapmany` (use `rowmapmany` instead), `recordreduce` (use `rowreduce`
instead), `recordselect` (use `rowselect` instead), `valueset` (use
``table.values(‘foo’).set()`` instead).

The following functions are no longer available in the root
:mod:`petl` namespace, but are still available from a subpackage if
you really need them: `iterdata` (use `data` instead), `iterdicts`
(use `dicts` instead), `iternamedtuples` (use `namedtuples` instead),
`iterrecords` (use `records` instead), `itervalues` (use `values`
instead).

The following functions have been renamed: `isordered` (renamed to
`issorted`), `StringSource` (renamed to `MemorySource`).

The function `selectre` has been removed as it duplicates
functionality, use `search` instead.

.. rubric:: Sorting and comparison

A major difference between Python 2 and Python 3 involves comparison
and sorting of objects of different types. Python 3 is a lot stricter
about what you can compare with what, e.g., ``None < 1 < 'foo'`` works
in Python 2.x but raises an exception in Python 3. The strict
comparison behaviour of Python 3 is generally a problem for typical
usages of :mod:`petl`, where data can be highly heterogeneous and a
column in a table may have a mixture of values of many different
types, including `None` for missing.

To maintain the usability of :mod:`petl` in this type of scenario, and
to ensure that the behaviour of :mod:`petl` is as consistent as
possible across different Python versions, the
:func:`petl.transform.sorts.sort` function and anything that depends
on it (as well as any other functions making use of rich comparisons)
emulate the relaxed comparison behaviour that is available under
Python 2.x. In fact :mod:`petl` goes further than this, allowing
comparison of a wider range of types than is possible under Python 2.x
(e.g., ``datetime`` with ``None``).

As the underlying code to achieve this has been completely reworked,
there may be inconsistencies or unexpected behaviour, so it's worth
testing carefully the results of any code previously run using
:mod:`petl` 0.x, especially if you are also migrating from Python 2 to
Python 3.

The different comparison behaviour under different Python versions may
also give unexpected results when selecting rows of a table. E.g., the
following will work under Python 2.x but raise an exception under
Python 3.4::

    >>> import petl as etl
    >>> table = [['foo', 'bar'],
    ...          ['a', 1],
    ...          ['b', None]]
    >>> # raises exception under Python 3
    ... etl.select(table, 'bar', lambda v: v > 0)

To get the more relaxed behaviour under Python 3.4,
use the :mod:`petl.transform.selects.selectgt` function, or wrap
values with :class:`petl.comparison.Comparable`, e.g.::

    >>> # works under Python 3
    ... etl.selectgt(table, 'bar', 0)
    +-----+-----+
    | foo | bar |
    +=====+=====+
    | 'a' |   1 |
    +-----+-----+

    >>> # or ...
    ... etl.select(table, 'bar', lambda v: v > etl.Comparable(0))
    +-----+-----+
    | foo | bar |
    +=====+=====+
    | 'a' |   1 |
    +-----+-----+

.. rubric:: New extract/load modules

Several new extract/load modules have been added, migrating
functionality previously available from the `petlx`_ package:

* :ref:`io_xls`
* :ref:`io_xlsx`
* :ref:`io_numpy`
* :ref:`io_pandas`
* :ref:`io_pytables`
* :ref:`io_whoosh`

These modules all have dependencies on third party packages, but these
have been kept as optional dependencies so are not required for
installing :mod:`petl`.

.. rubric:: New validate function

A new :func:`petl.transform.validation.validate` function has been
added to provide a convenient interface when validating a table
against a set of constraints.

.. rubric:: New intervals module

A new module has been added providing transformation functions based
on intervals, migrating functionality previously available from the
`petlx`_ package:

* :ref:`transform_intervals`

This module requires the `intervaltree
<https://github.com/chaimleib/intervaltree>`_ module.

.. rubric:: New configuration module

All configuration variables have been brought together into a new
:mod:`petl.config` module. See the source code for the variables
available, they should be self-explanatory.


.. rubric:: :mod:`petl.push` moved to :mod:`petlx`

The :mod:`petl.push` module remains in an experimental state and has
been moved to the `petlx`_ extensions project.

.. rubric:: Argument names and other minor changes

Argument names for a small number of functions have been changed to
create consistency across the API.

There are some other minor changes as well. If you are migrating from
:mod:`petl` version 0.x the best thing is to run your code and inspect
any errors. Email python-etl@googlegroups.com if you have any
questions.

.. rubric:: Source code reorganisation

The source code has been substantially reorganised. This should not
affect users of the :mod:`petl` package however as all functions in
the public API are available through the root :mod:`petl` namespace.

.. _petlx: http://petlx.readthedocs.org
