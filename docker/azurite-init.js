// Creates a blob container in Azurite with a Shared Key request (no
// dependency: runs with the node of the Azurite image).
//
//   node azurite-init.js <blob endpoint> <container>
//   node azurite-init.js http://azurite:10000/devstoreaccount1 franzoxide
const crypto = require("crypto");
const http = require("http");

const ACCOUNT = "devstoreaccount1";
// Azurite's well known development key.
const KEY =
  "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

const [endpoint, container] = process.argv.slice(2);
const url = new URL(`${endpoint}/${container}?restype=container`);
const date = new Date().toUTCString();
const version = "2021-12-02";
const canonicalHeaders = `x-ms-date:${date}\nx-ms-version:${version}\n`;
const canonicalResource = `/${ACCOUNT}${url.pathname}\nrestype:container`;
const toSign =
  ["PUT", "", "", "", "", "", "", "", "", "", "", ""].join("\n") +
  "\n" +
  canonicalHeaders +
  canonicalResource;
const signature = crypto
  .createHmac("sha256", Buffer.from(KEY, "base64"))
  .update(toSign, "utf8")
  .digest("base64");

const req = http.request(
  url,
  {
    method: "PUT",
    headers: {
      "x-ms-date": date,
      "x-ms-version": version,
      "Content-Length": 0,
      Authorization: `SharedKey ${ACCOUNT}:${signature}`,
    },
  },
  (res) => {
    // 201 created, 409 already there.
    const ok = res.statusCode === 201 || res.statusCode === 409;
    console.log(`container ${container}: ${res.statusCode}`);
    res.resume();
    process.exit(ok ? 0 : 1);
  },
);
req.on("error", (e) => {
  console.error(e.message);
  process.exit(1);
});
req.end();
