import pyarrow as pa
import pyarrow.flight as flight

data = pa.table({
    "status_code": pa.array([200, 404, 500, 200, 503, 404, 500, 503]),
    "service":     pa.array(["api", "auth", "api", "healthcheck", "payments", "api", "auth", "payments"]),
    "timestamp":   pa.array(["2026-03-01", "2026-03-02", "2026-03-03", "2026-03-04",
                              "2026-03-05", "2026-03-06", "2026-03-07", "2026-03-08"]),
})

class FlightServer(flight.FlightServerBase):
    def list_flights(self, context, criteria):
        descriptor = flight.FlightDescriptor.for_path("server_logs")
        endpoint = flight.FlightEndpoint("server_logs", [])
        yield flight.FlightInfo(data.schema, descriptor, [endpoint], -1, -1)

    def do_get(self, context, ticket):
        return flight.RecordBatchStream(data)

if __name__ == "__main__":
    import os
    port = os.environ.get("PORT", "47470")
    server = FlightServer(f"grpc://0.0.0.0:{port}")
    print(f"Flight server running on port {port}")
    print("Dataset: server_logs")
    server.serve()
