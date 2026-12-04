// Compiles our TS/TSX and the ESM-only packages (e.g. @sentry/scraps) to CommonJS.
// Type checking runs separately via `tsc --noEmit` in the test script.
const { transformSync: babelTransform } = require("@babel/core");
const { transformSync } = require("esbuild");

module.exports = {
  process(src, filename) {
    // Leave CommonJS packages alone; only ESM ones need converting.
    if (filename.includes("/node_modules/") && !/^\s*(import|export)\b/m.test(src)) {
      return { code: src };
    }
    const loader = /\.tsx$/.test(filename) ? "tsx" : /\.ts$/.test(filename) ? "ts" : "jsx";
    // jest.mock calls must run before the imports they mock. esbuild keeps
    // imports first, so those files stay ESM here and Babel hoists the mocks
    // while converting to CommonJS.
    const hoistMocks = src.includes("jest.mock(");
    const { code, map } = transformSync(src, {
      loader,
      format: hoistMocks ? "esm" : "cjs",
      target: "es2020",
      sourcemap: true,
      sourcefile: filename,
    });
    if (!hoistMocks) {
      return { code, map };
    }
    const result = babelTransform(code, {
      filename,
      babelrc: false,
      configFile: false,
      inputSourceMap: JSON.parse(map),
      sourceMaps: true,
      plugins: [
        "babel-plugin-jest-hoist",
        "@babel/plugin-transform-modules-commonjs",
      ],
    });
    return { code: result.code, map: result.map };
  },
};
