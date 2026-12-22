import csv, io, json, math, statistics, struct, time, urllib.request
from pathlib import Path
import avro.schema
from avro.io import BinaryEncoder, BinaryDecoder, DatumWriter, DatumReader
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
ROOT = Path(__file__).resolve().parent
rows = [json.loads(line) for line in (ROOT/"data/ev_records.jsonl").read_text().splitlines()]
schema_text = (ROOT/"ev_record.avsc").read_text()
schema = avro.schema.parse(schema_text)
body = json.dumps({"schema": schema_text}).encode()
request = urllib.request.Request("http://127.0.0.1:8081/subjects/ev-record-value/versions", data=body, headers={"Content-Type":"application/vnd.schemaregistry.v1+json"})
start = time.perf_counter_ns()
with urllib.request.urlopen(request, timeout=10) as response:
    schema_id = json.load(response)["id"]
register_ms = (time.perf_counter_ns()-start)/1e6
with urllib.request.urlopen(f"http://127.0.0.1:8081/schemas/ids/{schema_id}", timeout=10) as response:
    registered = json.load(response)["schema"]
assert json.loads(registered) == json.loads(schema_text)
f = descriptor_pb2.FileDescriptorProto(name="ev_record.proto", package="energy.ev", syntax="proto3")
loc = f.message_type.add(); loc.name = "Location"
rec = f.message_type.add(); rec.name = "EvRecord"
F = descriptor_pb2.FieldDescriptorProto
def add(msg, name, number, kind, type_name=None):
    field = msg.field.add(); field.name=name; field.number=number; field.label=F.LABEL_OPTIONAL; field.type=kind
    if type_name: field.type_name=type_name
add(loc,"lat",1,F.TYPE_DOUBLE); add(loc,"lon",2,F.TYPE_DOUBLE)
types = [("device_id",F.TYPE_STRING),("timestamp",F.TYPE_STRING),("power_output",F.TYPE_DOUBLE),("efficiency",F.TYPE_DOUBLE),("temperature",F.TYPE_DOUBLE),("voltage",F.TYPE_DOUBLE),("current",F.TYPE_DOUBLE),("status",F.TYPE_STRING),("city",F.TYPE_STRING),("location",F.TYPE_MESSAGE),("maintenance_hours",F.TYPE_INT32),("charging_power",F.TYPE_DOUBLE),("session_duration",F.TYPE_DOUBLE),("connector_type",F.TYPE_STRING)]
for number,(name,kind) in enumerate(types,1):
    add(rec,name,number,kind,".energy.ev.Location" if name=="location" else None)
pool=descriptor_pool.DescriptorPool(); pool.Add(f)
Record=message_factory.GetMessageClass(pool.FindMessageTypeByName("energy.ev.EvRecord"))
writer=DatumWriter(schema); reader=DatumReader(schema)
def encode_json(row):
    return json.dumps(row,ensure_ascii=False,separators=(",",":")).encode("utf-8")
def encode_avro(row):
    buffer=io.BytesIO(); writer.write(row,BinaryEncoder(buffer))
    return b"\x00"+struct.pack(">I",schema_id)+buffer.getvalue()
def encode_proto(row):
    return Record(**row).SerializeToString()
def decode_avro(data):
    assert data[0]==0 and struct.unpack(">I",data[1:5])[0]==schema_id
    return reader.read(BinaryDecoder(io.BytesIO(data[5:])))
def decode_proto(data):
    record=Record.FromString(data)
    return {name: ({"lat":record.location.lat,"lon":record.location.lon} if name=="location" else getattr(record,name)) for name,_ in types}
formats=[("json",encode_json,lambda b:json.loads(b)),("avro_registry",encode_avro,decode_avro),("protobuf",encode_proto,decode_proto)]
results=[]
for name,encode,decode in formats:
    for row in rows[:100]: encode(row)
    for repeat in range(1,4):
        samples=[]; payloads=[]
        for row in rows:
            start=time.perf_counter_ns(); data=encode(row); samples.append((time.perf_counter_ns()-start)/1000); payloads.append(data)
        assert all(decode(data)==row for data,row in zip(payloads,rows)), name
        ordered=sorted(samples)
        results.append({"format":name,"repeat":repeat,"n":len(rows),"mean_us":statistics.mean(samples),"p95_us":ordered[math.ceil(.95*len(ordered))-1],"mean_bytes":statistics.mean(map(len,payloads))})
out=ROOT/"results"
with (out/"serialization.csv").open("w",newline="") as stream:
    w=csv.DictWriter(stream,fieldnames=list(results[0])); w.writeheader(); w.writerows(results)
(out/"registry.json").write_text(json.dumps({"schema_id":schema_id,"register_ms":register_ms,"subject":"ev-record-value","records":len(rows),"verified":True},indent=2)+"\n")
print(f"Validated roundtrips for {len(rows)} records x 3 repeats x 3 formats; schema ID {schema_id}")
