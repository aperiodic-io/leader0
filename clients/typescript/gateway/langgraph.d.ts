import type { RunnableConfig } from '@langchain/core/runnables';
import { BaseCheckpointSaver, type ChannelVersions, type Checkpoint, type CheckpointListOptions, type CheckpointMetadata, type CheckpointTuple, type PendingWrite, type SerializerProtocol } from '@langchain/langgraph-checkpoint';
import { Leader0Error, type Leader0 } from './index.js';

/** An `exclusive` saver's checkpoint was refused, and not stored: the thread went on from its
 *  parent already, in another run. Read the thread again before going on. */
export class CheckpointConflict extends Leader0Error {}

/** A LangGraph checkpointer: a thread's checkpoints in a stream, resumed by any process.
 *  docs/LANGGRAPH.md: what `exclusive` does, what it keeps and what it does not. */
export class Leader0Saver extends BaseCheckpointSaver {
  /** `leader0`: the client, whose key reads and writes its first prefix. `prefix`: what the
   *  threads' streams are named under after it (`langgraph`). `threads`: how many threads' states
   *  this process keeps between calls (64; the least recently used are read again).
   *
   *  `exclusive`: a checkpoint is stored only on the latest one of its thread and namespace, so of
   *  two runs that go on from the same checkpoint one goes on, and the other's next checkpoint is
   *  refused (`CheckpointConflict`), whichever process each is in. Say `durability: 'sync'`. */
  constructor(leader0: Leader0, options?: { prefix?: string; exclusive?: boolean; serde?: SerializerProtocol; threads?: number });
  getTuple(config: RunnableConfig): Promise<CheckpointTuple | undefined>;
  list(config: RunnableConfig, options?: CheckpointListOptions): AsyncGenerator<CheckpointTuple>;
  put(config: RunnableConfig, checkpoint: Checkpoint, metadata: CheckpointMetadata, newVersions: ChannelVersions): Promise<RunnableConfig>;
  putWrites(config: RunnableConfig, writes: PendingWrite[], taskId: string, taskPath?: string): Promise<void>;
  deleteThread(threadId: string): Promise<void>;
  getNextVersion(current: number | undefined): number;
}
