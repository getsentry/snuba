/** @type {import('jest').Config} */
module.exports = {
  testEnvironment: 'jsdom',
  resolver: '<rootDir>/jest.resolver.js',
  transform: {
    '^.+\\.[jt]sx?$': '<rootDir>/jest.transform.js',
  },
  transformIgnorePatterns: [],
  moduleNameMapper: {
    "^SnubaAdmin/(.*)$": "<rootDir>/static/$1",
    "^@testing-library/react$": "<rootDir>/static/tests/testing_library.tsx",
  }
};
