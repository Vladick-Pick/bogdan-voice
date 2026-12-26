import { createInterface } from "node:readline/promises";
import { stdin, stdout } from "node:process";
import { prepare } from "./configuration.mjs";
const args = process.argv.slice(2), get = name => args[args.indexOf(name) + 1];
let dotUrl = args.includes("--dot-url") ? get("--dot-url") : undefined;
let phoneHost = args.includes("--host") ? get("--host") : undefined;
if (!dotUrl || !phoneHost) {
  if (!stdin.isTTY) throw new Error("Use --dot-url <your Dot URL> --host <your Mac hostname or IP>");
  const prompt = createInterface({ input: stdin, output: stdout });
  try {
    dotUrl ||= await prompt.question("Dot URL: ");
    phoneHost ||= await prompt.question("Loopback host: ");
  } finally { prompt.close(); }
}
if (args.some(arg => /^--(text|relay|voice)-port$/.test(arg))) throw new Error("Use --port for the single bridge endpoint");
const result = prepare({ dotUrl, phoneHost, requestedPort: args.includes("--port") ? get("--port") : undefined });
console.log("Pairing stored locally. Keep .dots-bridge private.");
console.log("Chrome extension: " + result.extension);
