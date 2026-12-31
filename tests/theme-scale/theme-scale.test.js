// Verifies FlyButter theme scale compliance, CSP safety, manifest-to-UI action
// consistency, and inline script syntax for FlowScriptPackage.
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const root = path.join(__dirname, "../..");
const pkgsDir = path.join(root, "packages");
const plugins = fs.readdirSync(pkgsDir).filter((d) => fs.existsSync(path.join(pkgsDir, d, "manifest.json")));

test("found flow.script plugin", () => {
  assert.deepEqual(plugins.sort(), ["flow.script"]);
});

test("radii come from FlyButter kernel shape scale with fallbacks", () => {
  for (const id of plugins) {
    const html = fs.readFileSync(path.join(pkgsDir, id, "ui/index.html"), "utf8");
    const ok = new Set([2, 3, 4, 5]);
    const raw = [...html.matchAll(/border-radius\s*:\s*(\d+)px\s*(?:!important)?\s*(?=[;}"'`\n])/g)].map((m) => +m[1]);
    const bad = raw.filter((v) => !ok.has(v));
    assert.deepEqual(bad, [], id + " has raw px border-radius >= 6px: " + bad.join(", "));

    const bare = [...html.matchAll(/var\((--fb-radius-[a-z]+)\)/g)].map((m) => m[1]);
    assert.deepEqual(bare, [], id + " uses radius tokens without fallback: " + bare.join(", "));
  }
});

test("UI page uses @flybutter:theme, valid inline JS, and respects sandbox CSP", () => {
  for (const id of plugins) {
    const html = fs.readFileSync(path.join(pkgsDir, id, "ui/index.html"), "utf8");
    assert.ok(html.includes("/* @flybutter:theme */"), id + " missing @flybutter:theme marker");
    assert.ok(!/localStorage\s*\./.test(html), id + " must not access localStorage inside opaque sandbox");
    assert.ok(!/<script[^>]+src=/.test(html), id + " must not load external scripts");
    assert.ok(!/<link[^>]+stylesheet/.test(html), id + " must not load external stylesheets");

    const scriptMatches = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)];
    assert.ok(scriptMatches.length >= 1, id + " has inline script");
    for (const m of scriptMatches) {
      assert.doesNotThrow(() => new Function(m[1]), id + " inline script must parse cleanly");
    }
  }
});

test("manifest actions cover every UI invoke call and version matches Go worker", () => {
  const manifest = JSON.parse(fs.readFileSync(path.join(pkgsDir, "flow.script/manifest.json"), "utf8"));
  assert.equal(manifest.apiVersion, "v1");
  assert.equal(manifest.id, "flow.script");
  assert.equal(manifest.runtime, 2);

  const workerSrc = fs.readFileSync(path.join(root, "cmd/flow-script-plugin/main.go"), "utf8");
  const verMatch = workerSrc.match(/pluginVersion\s*=\s*"([^"]+)"/);
  assert.ok(verMatch, "worker declares pluginVersion");
  assert.equal(manifest.version, verMatch[1], "manifest version must match worker pluginVersion");

  const page = manifest.contributes.pages[0];
  const declaredActions = new Set(page.actions.map((a) => a.id));
  const html = fs.readFileSync(path.join(pkgsDir, "flow.script/ui/index.html"), "utf8");
  const invoked = [...html.matchAll(/invoke\(\s*"([^"]+)"/g)].map((m) => m[1]);
  assert.ok(invoked.length > 0, "UI invokes bridge actions");
  for (const act of invoked) {
    assert.ok(declaredActions.has(act), `UI invokes undeclared action "${act}"`);
  }
  for (const a of page.actions) {
    assert.ok(workerSrc.includes(`case "${a.method}":`), `manifest method "${a.method}" not handled in worker`);
  }
});
