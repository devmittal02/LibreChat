import { Types } from 'mongoose';
import type { QueryFilter } from 'mongoose';
import { FileContext, CHANNEL_ARTIFACT_FILES_HARD_MAX } from 'librechat-data-provider';
import type {
  IMongoFile,
  ResponseArtifactFile,
  ResponseArtifactQuery,
  RunArtifactRunScope,
} from '~/types/file';
import { getTenantId, isReservedTenantId, SYSTEM_TENANT_ID } from '~/config/tenantContext';
import { SERVER_AUTHORED_MESSAGE_FILTER } from '~/utils/authored';

/** Null denotes an absent/expired owned response; query failures remain operational errors. */
export async function readResponseArtifactCatalog(
  mongoose: typeof import('mongoose'),
  scope: RunArtifactRunScope,
  query: ResponseArtifactQuery,
): Promise<ResponseArtifactFile[] | null> {
  if (
    [scope.userId, scope.conversationId, scope.runId].some(
      (value) => typeof value !== 'string' || !value.trim(),
    )
  )
    throw new TypeError('A complete response artifact scope is required');
  if (!['list', 'file', 'authorize'].includes(query.kind))
    throw new TypeError('Invalid response artifact query');
  const tenantId = scope.tenantId ?? undefined;
  const current = getTenantId();
  if (
    (tenantId != null &&
      (!tenantId.trim() || isReservedTenantId(tenantId) || tenantId === SYSTEM_TENANT_ID)) ||
    (current && current !== SYSTEM_TENANT_ID && current !== tenantId)
  )
    throw new TypeError('Response artifact tenant does not match authenticated scope');
  if (
    query.kind === 'list' &&
    (!Number.isSafeInteger(query.limit) ||
      query.limit < 1 ||
      query.limit > CHANNEL_ARTIFACT_FILES_HARD_MAX + 1)
  )
    throw new TypeError('Invalid response artifact page size');
  if (query.kind === 'file' && (typeof query.fileId !== 'string' || !query.fileId))
    throw new TypeError('A response artifact file ID is required');
  const partition = tenantId ?? { $in: [null, ''] };
  const expiry = { $or: [{ expiredAt: null }, { expiredAt: { $gt: new Date() } }] };
  const message = {
    user: scope.userId,
    tenantId: partition,
    conversationId: scope.conversationId,
    messageId: scope.runId,
    ...SERVER_AUTHORED_MESSAGE_FILTER,
    ...expiry,
  };
  const Message = mongoose.model('Message');
  if (query.kind === 'authorize') return (await Message.exists(message)) ? [] : null;
  const users: Array<string | Types.ObjectId> = [scope.userId];
  if (Types.ObjectId.isValid(scope.userId)) users.push(new Types.ObjectId(scope.userId));
  /**
   * Two plain queries rather than one `$lookup` with `let` + `pipeline`: Amazon DocumentDB and
   * Azure Cosmos DB for MongoDB reject correlated lookups ("$lookup on multiple join
   * conditions"), which made every channel reply report its attachments as unavailable.
   */
  const reply = await Message.findOne(message, { _id: 0, attachments: 1 }).lean<{
    attachments?: unknown;
  }>();
  if (!reply) return null;
  const attachments = Array.isArray(reply.attachments) ? reply.attachments : [];
  /** A code output counts only when the reply still references this exact file version. */
  const codeOutputVersions = attachments.flatMap((attachment) => {
    const fileId = (attachment as { file_id?: unknown } | null)?.file_id;
    const codeOutput = (
      attachment as { metadata?: { codeOutput?: { messageId?: unknown; sha256?: unknown } } } | null
    )?.metadata?.codeOutput;
    return typeof fileId === 'string' &&
      typeof codeOutput?.messageId === 'string' &&
      typeof codeOutput.sha256 === 'string'
      ? [
          {
            file_id: fileId,
            'metadata.codeOutput.messageId': codeOutput.messageId,
            'metadata.codeOutput.sha256': codeOutput.sha256,
          },
        ]
      : [];
  });
  const sources: QueryFilter<IMongoFile>[] = [
    { context: FileContext.run_artifact, 'metadata.runFile.runId': scope.runId },
  ];
  if (codeOutputVersions.length > 0) {
    sources.push({
      context: { $in: [FileContext.execute_code, FileContext.execute_code_snapshot] },
      'metadata.codeOutput.messageId': scope.runId,
      'metadata.codeOutput.sha256': /^[a-f0-9]{64}$/,
      $or: codeOutputVersions,
    });
  }
  const files = await mongoose
    .model<IMongoFile>('File')
    .find(
      {
        user: { $in: users },
        tenantId: partition,
        conversationId: scope.conversationId,
        ...(query.kind === 'file' ? { file_id: query.fileId } : {}),
        $and: [
          expiry,
          { $or: [{ expiresAt: null }, { expiresAt: { $gt: new Date() } }] },
          { $or: sources },
        ],
      },
      {
        _id: 0,
        file_id: 1,
        user: 1,
        tenantId: 1,
        conversationId: 1,
        filename: 1,
        filepath: 1,
        storageKey: 1,
        storageRegion: 1,
        bytes: 1,
        type: 1,
        source: 1,
        expiredAt: 1,
        expiresAt: 1,
        'metadata.codeOutput.sha256': 1,
      },
    )
    .sort({ createdAt: 1, file_id: 1 })
    .limit(query.kind === 'file' ? 1 : query.limit)
    .lean();
  return files.map(({ metadata, user, ...file }) => {
    const sha256 = (metadata as { codeOutput?: { sha256?: unknown } } | undefined)?.codeOutput
      ?.sha256;
    return {
      ...file,
      user: String(user),
      ...(typeof sha256 === 'string' ? { sha256 } : {}),
    } as ResponseArtifactFile;
  });
}
