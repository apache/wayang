#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import base64
from io import BytesIO
import struct

import cloudpickle
import pytest

from pywy.execution.util import SpecialLengths
from pywy.execution.worker import UTF8Deserializer, process
from pywy.operators.binary import JoinOperator


def _run_worker_udf(udf, records):
    """Run a serialized UDF through worker.process using the ProcessFeeder/ProcessReceiver framing."""
    encoded_udf = base64.b64encode(cloudpickle.dumps(udf))
    infile = BytesIO()
    infile.write(struct.pack("!i", len(encoded_udf)) + encoded_udf)
    for record in records:
        encoded = record.encode("utf-8")
        infile.write(struct.pack("!i", len(encoded)) + encoded)
    infile.write(struct.pack("!i", SpecialLengths.END_OF_DATA_SECTION))
    infile.seek(0)

    outfile = BytesIO()
    process(infile, outfile)

    remaining = infile.read()
    raw_bytes = outfile.getvalue()
    outfile.seek(0)
    decoded = list(UTF8Deserializer().load_stream(outfile))
    return decoded, raw_bytes, remaining


def _expected_frames(values):
    payloads = [value.encode("utf-8") for value in values]
    frames = b"".join(struct.pack("!i", len(value)) + value for value in payloads)
    return frames + struct.pack("!i", SpecialLengths.END_OF_DATA_SECTION)


# Regression for issue 915: JoinOperator key UDFs feed worker.dump_stream(), which
# iterates over the returned value. Returning the key directly split string/tuple keys
# across frames (leaving WrappedTransformationDescriptor with only the first item),
# dropped empty strings, and raised TypeError for non-iterable keys like int/float.
@pytest.mark.parametrize("record, expected_key", [
    ("('10', 'left')", "10"),
    ("('11', 'right')", "11"),
    ("('a', 'single')", "a"),
    ("('', 'empty')", ""),
    ("('雪 😀', 'unicode')", "雪 😀"),
    ("('line\\nfeed\\ttab', 'control')", "line\nfeed\ttab"),
    ("(10, 'int')", "10"),
    ("(0, 'zero')", "0"),
    ("(-2, 'negative')", "-2"),
    ("(3.5, 'float')", "3.5"),
    ("(True, 'bool-true')", "1"),
    ("(False, 'bool-false')", "0"),
    ("(('10', 'a'), 'tuple-key')", "('10', 'a')"),
])
@pytest.mark.parametrize("side", ["this_key_function", "that_key_function"])
def test_join_key_function_emits_single_complete_key_frame(record, expected_key, side):
    op = JoinOperator(lambda w: w[0], None, lambda w: w[0], (str, str))
    key_udf = getattr(op, side)

    decoded, raw_bytes, remaining = _run_worker_udf(key_udf, [record])

    assert decoded == [expected_key]
    assert raw_bytes == _expected_frames([expected_key])
    assert remaining == b""


def test_join_key_functions_distinguish_shared_prefix_string_keys():
    # WrappedTransformationDescriptor consumes only the first element from the worker
    # output stream; keys sharing a prefix ("10" vs "11") must yield distinct first frames
    # on both sides of JoinOperator.
    op = JoinOperator(lambda w: w[0], None, lambda w: w[1], (str, str))

    left_10, _, _ = _run_worker_udf(op.this_key_function, ["('10', 'alice')"])
    left_11, _, _ = _run_worker_udf(op.this_key_function, ["('11', 'bob')"])
    right_10, _, _ = _run_worker_udf(op.that_key_function, ["('x', '10')"])
    right_11, _, _ = _run_worker_udf(op.that_key_function, ["('y', '11')"])

    assert left_10[0] == right_10[0] == "10"
    assert left_11[0] == right_11[0] == "11"
    assert left_10[0] != left_11[0]


def test_join_key_function_handles_empty_and_multi_record_streams():
    # Matches worker.process()'s iterator-to-iterator contract: empty input yields
    # only END_OF_DATA_SECTION, and multi-record input emits one key frame per record.
    op = JoinOperator(lambda w: w[0], None, lambda w: w[0], (str, str))

    empty_decoded, empty_raw, empty_remaining = _run_worker_udf(op.this_key_function, [])
    assert empty_decoded == []
    assert empty_raw == _expected_frames([])
    assert empty_remaining == b""

    records = ["('10', 'a')", "('11', 'b')", "('', 'c')", "(42, 'd')"]
    expected = ["10", "11", "", "42"]
    decoded, raw_bytes, remaining = _run_worker_udf(op.that_key_function, records)
    assert decoded == expected
    assert raw_bytes == _expected_frames(expected)
    assert remaining == b""
