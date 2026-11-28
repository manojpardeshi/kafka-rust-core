const { createHmac } = require("node:crypto");
const { existsSync, writeFileSync } = require("node:fs");
const { request } = require("node:http");
const { createConnection } = require("node:net");

const host = "127.0.0.1";
const port = 10000;
const marker = "/tmp/kafka-slice-ready";

function fail(error) {
  console.error(error);
  process.exitCode = 1;
}

if (existsSync(marker)) {
  // Check the listener without writing to the Blob access log during tests.
  const socket = createConnection({ host, port }, () => socket.end());
  socket.setTimeout(1500, () => socket.destroy(new Error("Azurite listener timed out")));
  socket.on("error", fail);
} else {
  const account = "devstoreaccount1";
  const publicKey = Buffer.from(
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
    "base64",
  );
  const path = `/${account}/kafka-slice`;
  const date = new Date().toUTCString();
  const version = "2021-12-02";
  // Azure Shared Key signs the emulator account twice, once as the account and once in the URL.
  const canonical = [
    "PUT", "", "", "", "", "", "", "", "", "", "", "",
    `x-ms-date:${date}`, `x-ms-version:${version}`, `/${account}${path}`, "restype:container",
  ].join("\n");
  const signed = createHmac("sha256", publicKey).update(canonical).digest("base64");

  const create = request({
    host,
    port,
    method: "PUT",
    path: `${path}?restype=container`,
    headers: {
      Authorization: `SharedKey ${account}:${signed}`,
      "Content-Length": "0",
      "x-ms-date": date,
      "x-ms-version": version,
    },
  }, (response) => {
    response.resume();
    response.on("end", () => {
      if (response.statusCode === 201 || response.headers["x-ms-error-code"] === "ContainerAlreadyExists") {
        writeFileSync(marker, "");
      } else {
        fail(`Could not create kafka-slice: HTTP ${response.statusCode} ${response.headers["x-ms-error-code"] ?? ""}`);
      }
    });
  });
  create.setTimeout(1500, () => create.destroy(new Error("Azurite container creation timed out")));
  create.on("error", fail);
  create.end();
}
