// Some packages (e.g. @sentry/scraps) only publish an "import" export condition.
// Fall back to it only when normal CommonJS resolution fails, so dual packages keep loading their CJS build.
module.exports = (path, options) => {
  try {
    return options.defaultResolver(path, options);
  } catch (e) {
    return options.defaultResolver(path, {
      ...options,
      conditions: [...(options.conditions || []), "import"],
    });
  }
};
