import { defineConfig } from 'vitest/config';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const rootDir = path.dirname(fileURLToPath(import.meta.url));

export default defineConfig({
  resolve: {
    alias: {
      '@txbus/core': path.resolve(rootDir, 'packages/core/src/index.ts'),
      '@txbus/adapter-memory': path.resolve(rootDir, 'packages/adapter-memory/src/index.ts'),
      '@txbus/adapter-postgres': path.resolve(rootDir, 'packages/adapter-postgres/src/index.ts'),
      '@txbus/adapter-redis': path.resolve(rootDir, 'packages/adapter-redis/src/index.ts'),
      '@txbus/adapter-kafka': path.resolve(rootDir, 'packages/adapter-kafka/src/index.ts'),
      '@txbus/adapter-sqs': path.resolve(rootDir, 'packages/adapter-sqs/src/index.ts'),
      '@txbus/adapter-rabbitmq': path.resolve(rootDir, 'packages/adapter-rabbitmq/src/index.ts'),
    },
  },
  test: {
    globals: false,
    environment: 'node',
    include: [
      'packages/*/test/**/*.test.ts',
      'examples/*/test/**/*.test.ts',
      'recipes/test/**/*.test.ts',
    ],
    testTimeout: 15000,
  },
});
