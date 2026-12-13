<!---
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
--->

# PyWayang

Implementation of a python API for Apache Wayang

## Building from source
To build and install `pywy` as a python library, `build` is needed. It
can be installed using:
```shell
cd ./python
pip install --upgrade build
```
Installing this might require `python3.8-venv` to be installed on the
system.

After building the python package, execute the following steps to make
it available for your system (the sdist is named after the version in
`python/setup.cfg`, so the wildcard picks up whatever you just built):
```shell
python3 -m pip install dist/pywy-*.tar.gz
```

## Executing python code
In order to execute python code, the REST API needs to be running.
Compiling the assembly and executing the Main class for the REST API can
be done with the following steps:


Before compiling your code, make sure the required configuration variables
are set correctly in `wayang-api/wayang-api-python/src/main/resources/wayang-api-python-defaults.properties`.
This example `wayang-api-python-defaults.properties` can be used as a
guideline:

```
wayang.api.python.worker = /var/www/html/python/src/pywy/execution/worker.py
wayang.api.python.path = python3
wayang.api.python.env.path = /usr/local/lib/python3.8/dist-packages
```
The first configuration value needs to point to the location of your
apache wayang repository so that it can find the python worker that
executes UDFs (usually your current work directory +
`python/src/pywy/execution/worker.py`)
The second value is your command used for invoking python scripts.
Usually either python3 or just python.
The third value points to the directory in which python libraries are to
be found (usually where pip installs them).

- Package the project
```shell
./mvnw clean package -pl :wayang-assembly -Pdistribution
```

- Starting the REST API as a background process (`WAYANG_VERSION` is the
  project version from the root `pom.xml`)
```shell
cd wayang-assembly/target/
tar -xvf apache-wayang-assembly-WAYANG_VERSION-dist.tar.gz
cd wayang-WAYANG_VERSION
./bin/wayang-submit org.apache.wayang.api.json.Main &
```

Now, create and execute a python script like this:

```python
from pywy.dataquanta import WayangContext
from pywy.platforms.java import JavaPlugin
from pywy.platforms.spark import SparkPlugin

def word_count():
    ctx = WayangContext() \
        .register({JavaPlugin, SparkPlugin}) \
        .textfile("file:///README.md") \
        .flatmap(lambda w: w.split()) \
        .filter(lambda w: w.strip() != "") \
        .map(lambda w: (w.lower(), 1)) \
        .reduce_by_key(lambda t: t[0], lambda t1, t2: (t1[0], int(t1[1]) + int(t2[1]))) \
        .store_textfile("file:///wordcount-out-python.txt")

if __name__ == "__main__":
    word_count
```

By default, `pywy` submits plans to
`http://localhost:8080/wayang-api-json/submit-plan/json`. For a remote REST API
or another container, configure either the full URL:

```python
from pywy.configuration import Configuration
from pywy.dataquanta import WayangContext

configuration = Configuration()
configuration.set_property("wayang.api.python.url", "http://wayang-rest:8080/wayang-api-json/submit-plan/json")
ctx = WayangContext(configuration)
```

or configure host and port separately:

```python
configuration.set_property("wayang.api.python.host", "wayang-rest")
configuration.set_property("wayang.api.python.port", "8080")
```

The same values can be supplied through environment variables:
`WAYANG_API_URL`, or `WAYANG_API_HOST` and `WAYANG_API_PORT`.

## In-memory collections

`load_collection()` snapshots a Python list or tuple and returns a `DataQuanta`:

```python
from pywy.dataquanta import WayangContext
from pywy.platforms.java import JavaPlugin

ctx = WayangContext().register({JavaPlugin})
ctx.load_collection([1, 2, 3]).store_textfile("file:///tmp/numbers.txt")
```

Supported values are built-in strings, booleans, signed 64-bit integers, finite
floats, and nested lists or tuples. Tuples become lists. Empty and mixed
collections are supported. Input order and nested structure are preserved by
the source; subsequent operators/platforms determine result ordering. `None`,
mappings, sets, generators, custom objects, cyclic containers, out-of-range
integers, and non-finite floats are rejected before submission.

The current Python worker passes records to UDFs as strings, including records
from collection sources. Convert numeric inputs explicitly:

```python
(ctx.load_collection([1, 2, 3])
 .filter(lambda value: int(value) > 1, str)
 .map(lambda value: int(value) * 2, str, int)
 .store_textfile("file:///tmp/doubled.txt"))
```

This example uses the existing fusion of adjacent Python transformations into
one worker call. The standalone Python filter and primitive-typed map-to-text
paths have existing limitations (empty filter output and incompatible sink
types, respectively), also reproducible with text-file sources. Collection
input does not change those paths.

Nested values remain structured on the JVM, but reach Python UDFs and text sinks
in Java list notation, such as `[1, 2]`. This is not a JSON round-trip format.
Text sinks use the existing JVM string representation, one record per line;
embedded newlines in strings produce additional lines. File paths refer to the
backend's filesystem. Collection data is held in memory and sent in one JSON
request, so this source is intended for small local datasets.

This API requires a backend supporting literal `inputCollection.data.values`.
The backend continues to accept existing `inputCollection.data.udf` plans.

### Collecting results

Use `collect()` to execute a pipeline and receive a Python list:

```python
result = (ctx.load_collection([1, 2, 3])
          .map(lambda value: int(value) * 2, str, int)
          .collect())
# [2, 4, 6]
```

Empty results return `[]`. Supported result values are the same as collection
inputs: strings, booleans, signed 64-bit integers, finite floats, and nested
lists/tuples (tuples become lists). Unsupported values cause an error instead
of being converted to strings. Each call executes the pipeline again without
changing the graph. Result order depends on the operators and platform.

Adjacent Python transformations at the end of a collected pipeline run together
and encode their results before crossing the worker boundary. This preserves
their runtime types, including nested values, and supports standalone maps and
filters. Inputs to those transformations still follow the existing string-based
worker behavior: filtering `[1, 2, 3]` with `lambda x: int(x) > 1` yields
`["2", "3"]`. Map with `int` before filtering to retain numeric results in the
fused pipeline. Earlier worker boundaries, for example before a join, retain
their existing limitations; collecting cannot restore types already lost there.

The backend, Python client, and worker must all include collect support.
Execution failures raise `requests.HTTPError` with the backend error response;
invalid or unsupported responses raise `ValueError`. Results are materialized
in backend and client memory, so use this method for results that fit in memory.
`store_textfile()` and legacy REST responses retain their existing behavior.

## Docker

The Python API can be run with the Wayang REST API as a separate container.
Build the assembly first, then build the base Wayang image and the optional
Python-enabled image from the repository root:

```shell
./mvnw clean install -Dmaven.test.skip=true
./mvnw package -pl :wayang-assembly -Pdistribution -Dmaven.test.skip=true
docker buildx build --load -t apache-wayang:ci .
docker buildx build --load -f python/Dockerfile -t apache-wayang-python:ci .
```

Start the REST API and run the Python example on the same Docker network:

```shell
docker network create wayang-python
docker run -d --name wayang-rest --network wayang-python apache-wayang-python:ci
docker run --rm --network wayang-python \
  --entrypoint /usr/local/bin/wayang-python-entrypoint \
  -e WAYANG_API_HOST=wayang-rest \
  apache-wayang-python:ci \
  python python/examples/wordcount.py
docker rm -f wayang-rest
docker network rm wayang-python
```

### Testing python code 
You can run the python tests by using pytest, the requirements for the tests are listed in `python/src/pywy/requirements.txt`. To run the tests navigate to the base wayang folder, e.g. `/var/www/html` and run `pytest -s python/src/pywy` if you need to pass a specific configuration for your use case you can also add a config flag `pytest -s --config=pathToYourConfig python/src/pywy/`

The collection unit tests run without a backend:

```bash
PYTHONPATH=python/src pytest -q python/src/pywy/tests/test_load_collection.py \
  python/src/pywy/tests/test_collect.py
```

For the collection integration tests, build and install the JSON API and its
dependencies with JDK 17 (`./mvnw install -pl :wayang-api-json -am -DskipTests`).
Start `org.apache.wayang.api.json.Main` as described in the JSON API README, or use:

```bash
./mvnw -pl :wayang-api-json exec:java \
  -Dexec.mainClass=org.apache.wayang.api.json.Main -Dexec.args=8080 \
  -Dwayang.configuration=file:///absolute/path/to/wayang.properties
```

The properties file must set `wayang.api.python.path` to the Python executable,
`wayang.api.python.worker` to the absolute path of
`python/src/pywy/execution/worker.py`, and `wayang.api.python.env.path` to the
absolute path of `python/src`. Run from the repository root against a backend
on the same machine (the tests read its output files):

```bash
PYTHONPATH=python/src \
PYWAYANG_INTEGRATION_URL=http://localhost:8080/wayang-api-json/submit-plan/json \
pytest -q python/src/pywy/tests/test_load_collection_integration.py \
  python/src/pywy/tests/test_collect_integration.py
```

Without `PYWAYANG_INTEGRATION_URL`, these integration tests explicitly skip.
The collect tests cover typed results, repeated execution, backend failures,
and compatibility with text sinks and legacy REST clients. Set
`PYWAYANG_TEST_SPARK=1` to also exercise collection on local Spark; the backend
must be configured to run Spark with the JVM options required by JDK 17.
The [wayang-submit launcher](../bin/wayang-submit) supplies these options. When
starting the backend with Maven, pass its `--add-opens` options in `MAVEN_OPTS`.
