/**
 * Priority levels for queued tasks
 */
export enum Priority {
  LOW = 1,
  NORMAL = 5,
  HIGH = 8,
  CRITICAL = 10,
}

/**
 * Configuration options for the AsyncThrottleLimiter
 */
export interface ThrottleOptions {
  /**
   * Maximum number of concurrent operations
   * @default 1
   */
  maxConcurrent?: number;

  /**
   * Maximum number of tasks in the queue
   * When the queue is full, new tasks will be rejected with a QueueFullError
   * @default Infinity
   */
  maxQueueSize?: number;

  /**
   * Minimum delay between task starts (in milliseconds)
   * Useful for rate limiting to avoid overwhelming external APIs
   * @default 0
   */
  minDelayBetweenTasks?: number;

  /**
   * Timeout for individual tasks (in milliseconds)
   * @default 30000 (30 seconds)
   */
  taskTimeout?: number;

  /**
   * Callback called when a task completes (success or failure)
   */
  onTaskComplete?: (result: TaskResult) => void;

  /**
   * Callback called when the queue is full and a task is rejected
   */
  onQueueFull?: (task: QueuedTask) => void;
}

/**
 * Result of a task execution
 */
export interface TaskResult {
  success: boolean;
  duration: number;
  error?: Error;
  task?: QueuedTask;
}

/**
 * A queued task awaiting execution
 */
export interface QueuedTask<T = any> {
  id: string;
  fn: () => Promise<T>;
  priority: Priority;
  createdAt: number;
  timeout?: number;
}

/**
 * Error thrown when the queue is full
 */
export class QueueFullError extends Error {
  constructor(message: string = 'Queue is full, task rejected') {
    super(message);
    this.name = 'QueueFullError';
  }
}

/**
 * Error thrown when a task times out
 */
export class TaskTimeoutError extends Error {
  constructor(taskId: string) {
    super(`Task ${taskId} timed out`);
    this.name = 'TaskTimeoutError';
  }
}

/**
 * Statistics about the limiter's performance
 */
export interface LimiterStats {
  completedTasks: number;
  failedTasks: number;
  averageTaskDuration: number;
  currentQueueSize: number;
  currentlyRunning: number;
}

/**
 * AsyncThrottleLimiter - A flexible async operation throttle/rate limiter
 *
 * Features:
 * - Concurrent task limiting
 * - Priority queue management
 * - Queue size limits with backpressure
 * - Per-task timeout support
 * - Delay between task starts (rate limiting)
 * - Comprehensive statistics and callbacks
 *
 * @example
 * ```ts
 * const limiter = new AsyncThrottleLimiter({
 *   maxConcurrent: 5,
 *   maxQueueSize: 100,
 *   minDelayBetweenTasks: 100, // 100ms between task starts
 * });
 *
 * // Add tasks to the queue
 * await limiter.schedule(async () => {
 *   // Your async operation
 * }, Priority.HIGH);
 * ```
 */
export class AsyncThrottleLimiter {
  private queue: QueuedTask[] = [];
  private running: Set<string> = new Set();
  private completedTasks: number = 0;
  private failedTasks: number = 0;
  private totalTaskDuration: number = 0;
  private lastTaskStartTime: number = 0;

  private readonly maxConcurrent: number;
  private readonly maxQueueSize: number;
  private readonly minDelayBetweenTasks: number;
  private readonly defaultTaskTimeout: number;
  private readonly onTaskComplete?: (result: TaskResult) => void;
  private readonly onQueueFull?: (task: QueuedTask) => void;

  constructor(options: ThrottleOptions = {}) {
    this.maxConcurrent = options.maxConcurrent ?? 1;
    this.maxQueueSize = options.maxQueueSize ?? Infinity;
    this.minDelayBetweenTasks = options.minDelayBetweenTasks ?? 0;
    this.defaultTaskTimeout = options.taskTimeout ?? 30000;
    this.onTaskComplete = options.onTaskComplete;
    this.onQueueFull = options.onQueueFull;
  }

  /**
   * Schedule a task for execution
   *
   * @param fn - The async function to execute
   * @param priority - Task priority (higher = executed first)
   * @param timeout - Optional timeout override
   * @returns Promise that resolves with the task result
   * @throws QueueFullError if the queue is full
   */
  async schedule<T>(
    fn: () => Promise<T>,
    priority: Priority = Priority.NORMAL,
    timeout?: number
  ): Promise<T> {
    return new Promise((resolve, reject) => {
      const taskId = this.generateTaskId();
      const task: QueuedTask<T> = {
        id: taskId,
        fn,
        priority,
        createdAt: Date.now(),
        timeout: timeout ?? this.defaultTaskTimeout,
      };

      // Check if queue is full
      if (this.queue.length >= this.maxQueueSize) {
        const error = new QueueFullError();
        if (this.onQueueFull) {
          this.onQueueFull(task);
        }
        reject(error);
        return;
      }

      // Add to queue (sorted by priority, then creation time)
      this.addToQueue(task);

      // Set up the task promise resolution
      this.executeTask(task, resolve, reject);
    });
  }

  /**
   * Execute a task from the queue
   */
  private async executeTask<T>(
    task: QueuedTask<T>,
    resolve: (value: T) => void,
    reject: (error: Error) => void
  ): Promise<void> {
    try {
      // Wait for our turn in the queue
      await this.waitForTurn(task);

      // Check if task is still in queue (might have been cancelled)
      if (!this.running.has(task.id)) {
        return;
      }

      const startTime = Date.now();

      // Apply minimum delay between task starts
      await this.applyDelay();

      // Execute the task with timeout
      const result = await this.withTimeout(task.fn(), task.timeout!, task.id);

      const duration = Date.now() - startTime;
      this.completeTask(task, true, duration);

      resolve(result as T);
    } catch (error) {
      const duration = Date.now() - task.createdAt;
      this.completeTask(task, false, duration, error as Error);
      reject(error as Error);
    }
  }

  /**
   * Wait for the task's turn to execute
   */
  private async waitForTurn(task: QueuedTask): Promise<void> {
    // Wait for available slot
    while (this.running.size >= this.maxConcurrent) {
      await this.sleep(10);
    }

    // Mark as running
    this.running.add(task.id);
  }

  /**
   * Apply minimum delay between task starts
   */
  private async applyDelay(): Promise<void> {
    const now = Date.now();
    const timeSinceLastTask = now - this.lastTaskStartTime;

    if (this.minDelayBetweenTasks > 0 && timeSinceLastTask < this.minDelayBetweenTasks) {
      const delay = this.minDelayBetweenTasks - timeSinceLastTask;
      await this.sleep(delay);
    }

    this.lastTaskStartTime = Date.now();
  }

  /**
   * Wrap a promise with timeout
   */
  private async withTimeout<T>(
    promise: Promise<T>,
    timeout: number,
    taskId: string
  ): Promise<T> {
    return Promise.race([
      promise,
      new Promise<T>((_, reject) =>
        setTimeout(() => reject(new TaskTimeoutError(taskId)), timeout)
      ),
    ]);
  }

  /**
   * Complete a task and update statistics
   */
  private completeTask(
    task: QueuedTask,
    success: boolean,
    duration: number,
    error?: Error
  ): void {
    this.running.delete(task.id);
    this.totalTaskDuration += duration;

    if (success) {
      this.completedTasks++;
    } else {
      this.failedTasks++;
    }

    if (this.onTaskComplete) {
      this.onTaskComplete({
        success,
        duration,
        error,
        task,
      });
    }
  }

  /**
   * Add task to priority queue
   */
  private addToQueue(task: QueuedTask): void {
    this.queue.push(task);
    this.sortQueue();
  }

  /**
   * Sort queue by priority (descending) then creation time (ascending)
   */
  private sortQueue(): void {
    this.queue.sort((a, b) => {
      if (a.priority !== b.priority) {
        return b.priority - a.priority;
      }
      return a.createdAt - b.createdAt;
    });
  }

  /**
   * Get current statistics
   */
  getStats(): LimiterStats {
    const totalTasks = this.completedTasks + this.failedTasks;
    const averageDuration = totalTasks > 0 ? this.totalTaskDuration / totalTasks : 0;

    return {
      completedTasks: this.completedTasks,
      failedTasks: this.failedTasks,
      averageTaskDuration: Math.round(averageDuration),
      currentQueueSize: this.queue.length,
      currentlyRunning: this.running.size,
    };
  }

  /**
   * Clear all pending tasks
   */
  clearQueue(): number {
    const count = this.queue.length;
    this.queue = [];
    return count;
  }

  /**
   * Get the number of pending tasks in the queue
   */
  getQueueSize(): number {
    return this.queue.length;
  }

  /**
   * Check if the limiter is idle (no running or queued tasks)
   */
  isIdle(): boolean {
    return this.queue.length === 0 && this.running.size === 0;
  }

  /**
   * Wait for all queued tasks to complete
   */
  async drain(): Promise<void> {
    while (!this.isIdle()) {
      await this.sleep(50);
    }
  }

  /**
   * Generate a unique task ID
   */
  private generateTaskId(): string {
    return `task_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
  }

  /**
   * Sleep for a specified duration
   */
  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }
}
