import mongoose from 'mongoose';
import { createHash } from 'node:crypto';
import { MongoMemoryServer } from 'mongodb-memory-server';
import { FileContext, FileSources } from 'librechat-data-provider';
import type { RunArtifactRunScope } from '~/types/file';
import { tenantStorage, runAsSystem } from '~/config/tenantContext';
import { readResponseArtifactCatalog } from './artifacts';
import { createModels } from '~/models';

let mongo: MongoMemoryServer;
const userId = new mongoose.Types.ObjectId().toString();
const scope: RunArtifactRunScope = {
  userId,
  tenantId: 'tenant-a',
  conversationId: 'conversation-a',
  runId: 'response-a',
};
const sha256 = createHash('sha256').update('result').digest('hex');
const inTenant = <T>(work: () => Promise<T>) => tenantStorage.run({ tenantId: 'tenant-a' }, work);

beforeAll(async () => {
  mongo = await MongoMemoryServer.create();
  await mongoose.connect(mongo.getUri());
  createModels(mongoose);
}, 60000);

afterAll(async () => {
  await mongoose.disconnect();
  await mongo?.stop();
});

beforeEach(async () => {
  jest.restoreAllMocks();
  await runAsSystem(() =>
    Promise.all([mongoose.models.File.deleteMany({}), mongoose.models.Message.deleteMany({})]),
  );
  const metadata = { codeOutput: { messageId: scope.runId, sha256 } };
  await inTenant(async () => {
    await mongoose.models.File.create({
      file_id: 'code-output',
      user: userId,
      tenantId: scope.tenantId,
      conversationId: scope.conversationId,
      messageId: scope.runId,
      filename: 'result.txt',
      filepath: '/uploads/result.txt',
      bytes: 6,
      type: 'text/plain',
      source: FileSources.local,
      context: FileContext.execute_code,
      metadata,
    });
    await mongoose.models.Message.create({
      user: userId,
      tenantId: scope.tenantId,
      conversationId: scope.conversationId,
      messageId: scope.runId,
      isCreatedByUser: false,
      sender: 'Agent',
      endpoint: 'agents',
      model: 'agent-a',
      text: 'Owned response',
      attachments: [{ file_id: 'code-output', metadata }],
    });
  });
});

describe('readResponseArtifactCatalog', () => {
  /** Amazon DocumentDB and Azure Cosmos DB for MongoDB reject correlated `$lookup` stages. */
  it('reads the catalog without an aggregation pipeline', async () => {
    const aggregate = jest.spyOn(mongoose.Model, 'aggregate');
    const list = await inTenant(() =>
      readResponseArtifactCatalog(mongoose, scope, { kind: 'list', limit: 3 }),
    );
    const file = await inTenant(() =>
      readResponseArtifactCatalog(mongoose, scope, { kind: 'file', fileId: 'code-output' }),
    );
    expect(aggregate).not.toHaveBeenCalled();
    for (const files of [list, file]) {
      expect(files).toEqual([
        expect.objectContaining({ file_id: 'code-output', user: userId, sha256 }),
      ]);
      expect(files?.[0]).not.toHaveProperty('metadata');
      expect(files?.[0]).not.toHaveProperty('_id');
    }
  });

  it('returns null for a missing response and an empty catalog when nothing is attached', async () => {
    const missing = { ...scope, runId: 'response-missing' };
    await expect(
      inTenant(() => readResponseArtifactCatalog(mongoose, missing, { kind: 'list', limit: 3 })),
    ).resolves.toBeNull();
    await runAsSystem(() =>
      mongoose.models.Message.updateOne({ messageId: scope.runId }, { $set: { attachments: [] } }),
    );
    await expect(
      inTenant(() => readResponseArtifactCatalog(mongoose, scope, { kind: 'list', limit: 3 })),
    ).resolves.toEqual([]);
  });

  it('ignores attachments whose code-output version does not match the stored file', async () => {
    await runAsSystem(() =>
      mongoose.models.Message.updateOne(
        { messageId: scope.runId },
        {
          $set: {
            attachments: [
              { file_id: 'code-output', metadata: { codeOutput: { messageId: scope.runId } } },
              {
                file_id: 'code-output',
                metadata: { codeOutput: { messageId: scope.runId, sha256: 'f'.repeat(64) } },
              },
            ],
          },
        },
      ),
    );
    await expect(
      inTenant(() => readResponseArtifactCatalog(mongoose, scope, { kind: 'list', limit: 3 })),
    ).resolves.toEqual([]);
  });
});
