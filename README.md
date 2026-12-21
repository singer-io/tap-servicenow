# tap-servicenow

This is a [Singer](https://singer.io) tap that produces JSON-formatted data
following the [Singer
spec](https://github.com/singer-io/getting-started/blob/master/docs/SPEC.md).

This tap:

- Pulls raw data from the [ServiceNow API].

- Outputs the schema for each resource
- Incrementally pulls data based on the input state




## Authentication

## Quick Start

1. Install

    Clone this repository, and then install using setup.py. We recommend using a virtualenv:

    ```bash
    > virtualenv -p python3 venv
    > source venv/bin/activate
    > python setup.py install
    OR
    > cd .../tap-servicenow
    > pip install -e .
    ```
2. Dependent libraries. The following dependent libraries were installed.
    ```bash
    > pip install singer-python
    > pip install target-stitch
    > pip install target-json

    ```
    - [singer-tools](https://github.com/singer-io/singer-tools)
    - [target-stitch](https://github.com/singer-io/target-stitch)

3. Create your tap's `config.json` file.  The tap config file for this tap should include these entries:
   - `start_date` - the default value to use if no bookmark exists for an endpoint (rfc3339 date string)
   - `user_agent` (string, optional): Process and email for API logging purposes. Example: `tap-servicenow <api_user_email@your_company.com>`
   - `request_timeout` (integer, `300`): Max time for which request should wait to get a response. Default request_timeout is 300 seconds.

    ```json
    {
        "start_date": "2019-01-01T00:00:00Z",
        "user_agent": "tap-servicenow <api_user_email@your_company.com>",
        "request_timeout": 300
    }```

    Optionally, also create a `state.json` file. `currently_syncing` is an optional attribute used for identifying the last object to be synced in case the job is interrupted mid-stream. The next run would begin where the last job left off.

    ```json
    {
        "currently_syncing": "engage",
        "bookmarks": {
            "export": "2019-09-27T22:34:39.000000Z",
            "funnels": "2019-09-28T15:30:26.000000Z",
            "revenue": "2019-09-28T18:23:53Z"
        }
    }
    ```

4. Run the Tap in Discovery Mode
    This creates a catalog.json for selecting objects/fields to integrate:
    ```bash
    tap-servicenow --config config.json --discover > catalog.json
    ```
   See the Singer docs on discovery mode
   [here](https://github.com/singer-io/getting-started/blob/master/docs/DISCOVERY_MODE.md#discovery-mode).

5. Run the Tap in Sync Mode (with catalog) and [write out to state file](https://github.com/singer-io/getting-started/blob/master/docs/RUNNING_AND_DEVELOPING.md#running-a-singer-tap-with-a-singer-target)

    For Sync mode:
    ```bash
    > tap-servicenow --config tap_config.json --catalog catalog.json > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```
    To load to json files to verify outputs:
    ```bash
    > tap-servicenow --config tap_config.json --catalog catalog.json | target-json > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```
    To pseudo-load to [Stitch Import API](https://github.com/singer-io/target-stitch) with dry run:
    ```bash
    > tap-servicenow --config tap_config.json --catalog catalog.json | target-stitch --config target_config.json --dry-run > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```

### Resuming interrupted FULL_TABLE streams

Selected root FULL_TABLE streams can checkpoint after each completed page.
The tap orders records by their primary key and resumes with a strict
greater-than filter.
For example, an interrupted stream selecting only `sys_id` may have this state:

```json
{
  "bookmarks": {
    "example_table": {
      "resume_after": "0123456789abcdef0123456789abcdef",
      "resume_order": "sys_id asc;projection_sha256=7507e299119d658828309293431ace89df54efa16b58d6acc89399b59958a88d"
    }
  }
}
```

The tap removes these fields after a successful load. It preserves unrelated
state and does not change incremental bookmarks. Checkpoints are written only
after the page's child work completes; a partially processed page can be
re-read after an interruption.

Checkpointing requires the standard dynamic table read path, a single named
string primary key with lowercase 32-character hexadecimal values, a reliable
count, and a working ordered range query. Keys of other types and composite
keys fall back to a normal full load. Discovery currently assigns `sys_id` as
the primary key to every discovered table. When both catalog key properties
and `table-key-properties` metadata are present, they must agree. Streams with
independently bookmarked descendants or custom child read paths are excluded.
Existing encoded filters are retained, including `^OR` and `^NQ` branches;
queries with an existing ordering or escaped carets, and requests with other
custom parameters, use the normal full-load path instead. `resume_order`
contains a hash of the requested fields and, for filtered streams, a hash of
the filter. A changed projection or filter invalidates the checkpoint; older
checkpoints without the projection hash also restart as a full load. The tap
checks the range query and count before checkpointing each page and verifies that keys
are present, well-formed and strictly increasing. If a check fails or saved
state is invalid, it clears the checkpoint and restarts the full load. Source
errors during ordinary data requests still fail the sync.

Fresh loads of tables of at most one page use the ordinary full-load path and
incur no extra checkpoint requests. Larger eligible tables are requested in
primary-key order and incur up to two verification requests per checkpoint.
Resume positions are logged as primary-key values. A saved position has no expiry: rows
inserted before it while a sync is interrupted are not picked up until a
subsequent full load. Runtime checks cannot prove that a source will not
silently violate ordering or filtering on a later page. Target behavior after
an interruption must be validated separately.

6. Test the Tap
    While developing the servicenow tap, the following utilities were run in accordance with Singer.io best practices:
    Pylint to improve [code quality](https://github.com/singer-io/getting-started/blob/master/docs/BEST_PRACTICES.md#code-quality):
    ```bash
    > pylint tap_servicenow -d missing-docstring -d logging-format-interpolation -d too-many-locals -d too-many-arguments
    ```
    Pylint test resulted in the following score:
    ```bash
    Your code has been rated at 9.67/10
    ```

    To [check the tap](https://github.com/singer-io/singer-tools#singer-check-tap) and verify working:
    ```bash
    > tap_servicenow --config tap_config.json --catalog catalog.json | singer-check-tap > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```

    #### Unit Tests

    Unit tests may be run with the following.

    ```
    python -m pytest --verbose
    ```

    Note, you may need to install test dependencies.

    ```
    pip install -e .'[dev]'
    ```
---

Copyright &copy; 2019 Stitch
