/*! ******************************************************************************
 *
 * Pentaho
 *
 * Copyright (C) 2026 by Pentaho Canada Inc. : http://www.pentaho.com
 *
 * Use of this software is governed by the Business Source License included
 * in the LICENSE.TXT file.
 *
 * Change Date: 2030-06-15
 ******************************************************************************/
package org.pentaho.platform.plugin.kettle;

import org.apache.commons.logging.Log;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.extension.ExtensionPointInterface;
import org.pentaho.di.core.extension.ExtensionPointMap;
import org.pentaho.di.core.extension.ExtensionPointPluginType;
import org.pentaho.di.core.extension.KettleExtensionPoint;
import org.pentaho.di.core.plugins.ClassLoadingPluginInterface;
import org.pentaho.di.core.plugins.Plugin;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.job.DelegationListener;
import org.pentaho.di.job.Job;
import org.pentaho.di.job.JobExecutionConfiguration;
import org.pentaho.di.job.JobListener;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransAdapter;
import org.pentaho.di.trans.TransExecutionConfiguration;
import org.pentaho.di.trans.TransMeta.TransformationType;
import org.pentaho.di.trans.step.StepInitThread;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Metrics ownership for one scheduled execution, not a general engine disposal policy.
 * The global extension plugins are stateless: owners are found through actual engine parents/delegation listeners,
 * never through LoggingObject metadata, a thread-local, or a static map of executions.
 */
final class ScheduledExecutionMetrics implements DelegationListener {
  // Fail closed rather than replacing the original leak with an unbounded per-execution tracker.
  private static final int MAX_TRACKED_CHANNELS = 10000;
  private final Log log;
  private final String rootId;
  private final Set<Completion> pending = new HashSet<>();
  private final Set<String> completed = new HashSet<>();
  private final Map<String, Integer> pendingByChannel = new HashMap<>();
  private final Map<String, Set<Completion>> synchronousChildren = new HashMap<>();
  private final Deque<Completion> ready = new ArrayDeque<>();
  private final Set<StepInitThread> initializing = Collections.newSetFromMap( new IdentityHashMap<>() );
  private Consumer<Set<String>> release;
  private boolean workerRunning;
  private boolean abandoned;

  ScheduledExecutionMetrics( Trans root, Log log ) {
    this.rootId = root.getLogChannelId();
    this.log = log;
    root.addDelegationListener( this );
  }

  ScheduledExecutionMetrics( Job root, Log log ) {
    this.rootId = root.getLogChannelId();
    this.log = log;
    root.addDelegationListener( this );
  }

  /** Install a fixed number of observers, including after KettleEnvironment.reset(). */
  static synchronized void install() throws KettlePluginException {
    ExtensionPointMap.getInstance();
    for ( KettleExtensionPoint point : new KettleExtensionPoint[] {
      KettleExtensionPoint.TransformationPrepareExecution, KettleExtensionPoint.JobStart,
      KettleExtensionPoint.StepBeforeInitialize, KettleExtensionPoint.StepAfterInitialize } ) {
      String id = "PdiActionMetrics-" + point.id;
      PluginRegistry registry = PluginRegistry.getInstance();
      if ( registry.findPluginWithId( ExtensionPointPluginType.class, id ) == null ) {
        registry.registerPlugin( ExtensionPointPluginType.class, new ObserverPlugin( id, point ) );
      }
    }
  }

  @Override public void jobDelegationStarted( Job job, JobExecutionConfiguration configuration ) {
    track( job );
  }

  @Override public void transformationDelegationStarted( Trans trans, TransExecutionConfiguration configuration ) {
    track( trans );
  }

  private void track( Job job ) {
    if ( job.getDelegationListeners().contains( this ) ) {
      return;
    }
    Completion completion = reserve( job.getLogChannelId(), () -> {
      // This getter takes the INTERNAL jobListeners monitor (the returned list itself is only a copy).
      // A completion callback alone, Job.isFinished(), and Job.isAlive() on JobEntryJobRunner jobs are not barriers.
      job.getJobListeners();
      if ( job.isStopped() || job.getErrors() > 0 || ( job.getResult() != null
          && job.getResult().getNrErrors() > 0 ) ) {
        // Interrupted parallel-entry joins and cancellation can leave branches running after JobFinish.
        abandon();
      }
    }, null );
    if ( completion == null ) {
      return;
    }
    job.addDelegationListener( this );
    job.addJobListener( new JobListener() {
      @Override public void jobStarted( Job started ) {
        // No action.
      }

      @Override public void jobFinished( Job finished ) {
        finished( completion );
      }
    } );
  }

  private void track( Trans trans ) {
    if ( trans.getDelegationListeners().contains( this ) ) {
      return;
    }
    boolean synchronous = trans.getTransMeta().getTransformationType() == TransformationType.SingleThreaded;
    String synchronousParent = synchronous ? parentChannel( trans ) : null;
    Completion completion = reserve( trans.getLogChannelId(), synchronous ? () -> {
      // The certified parent has already crossed the synchronous child's completion barrier.
    } : () -> {
      // fireTransFinishedListeners holds this monitor through ALL callbacks and the queue signal. Do not consume
      // waitUntilFinished's queue a second time: the engine's own waiter may already have consumed its only signal.
      synchronized ( trans.getTransListeners() ) {
        // Acquiring/releasing the dispatch monitor after our callback is the barrier.
      }
    }, synchronousParent );
    if ( completion == null ) {
      return;
    }
    trans.addDelegationListener( this );
    if ( synchronous ) {
      // SingleThreadedTransExecutor runs/disposes synchronously in its owning step and does not fire TransListener.
      // Its parent's completion, plus every independently running descendant below it, is the barrier.
      return;
    }
    trans.addTransListener( new TransAdapter() {
      @Override public void transFinished( Trans finished ) {
        finished( completion );
      }
    } );
  }

  private static String parentChannel( Trans trans ) {
    if ( trans.getParentTrans() != null ) {
      return trans.getParentTrans().getLogChannelId();
    }
    if ( trans.getParentJob() != null ) {
      return trans.getParentJob().getLogChannelId();
    }
    return null;
  }

  private synchronized Completion reserve( String id, Runnable barrier, String synchronousParent ) {
    if ( abandoned ) {
      return null;
    }
    // Count retained tokens plus distinct certificates, not lifetime engine registrations. A pending engine
    // reusing a completed channel still needs its own token until its listener barrier has been crossed.
    if ( pending.size() + completed.size() >= MAX_TRACKED_CHANNELS ) {
      abandon();
      log.warn( "Retaining metrics: scheduled execution exceeded the metrics ownership limit" );
      return null;
    }
    // Publish a fully initialized token: another child's drain can certify synchronous children immediately.
    Completion completion = new Completion( id, barrier, synchronousParent );
    // Completion tokens are per ENGINE, not per channel: JobEntryTrans reuses its job-entry channel across runs.
    pending.add( completion );
    pendingByChannel.merge( id, 1, Integer::sum );
    if ( synchronousParent != null ) {
      synchronousChildren.computeIfAbsent( synchronousParent, key -> new HashSet<>() ).add( completion );
      certifySynchronousChildren( synchronousParent );
      schedule();
    }
    return completion;
  }

  private synchronized void finished( Completion completion ) {
    if ( abandoned || !pending.contains( completion ) || completion.called ) {
      return;
    }
    completion.called = true;
    ready.addLast( completion );
    schedule();
  }

  /** Called only after PdiAction has crossed the root's wait barrier and finished using it. */
  synchronized void release( Consumer<Set<String>> cleanup ) {
    if ( abandoned ) {
      return;
    }
    release = cleanup;
    if ( !completed.contains( rootId ) && pending.size() + completed.size() >= MAX_TRACKED_CHANNELS ) {
      abandon();
      log.warn( "Retaining metrics: scheduled execution exceeded the metrics ownership limit" );
      return;
    }
    completed.add( rootId );
    certifySynchronousChildren( rootId );
    if ( pending.isEmpty() && initializing.isEmpty() ) {
      dispose();
    } else {
      schedule();
    }
  }

  /** An unsuccessful root wait is not permission to dispose possibly active descendants. */
  synchronized void abandon() {
    abandoned = true;
    release = null;
    for ( Completion completion : pending ) {
      completion.barrier = null;
    }
    pending.clear();
    completed.clear();
    pendingByChannel.clear();
    synchronousChildren.clear();
    ready.clear();
    initializing.clear();
  }

  private void schedule() {
    if ( abandoned || workerRunning || ready.isEmpty() ) {
      return;
    }
    // Drain completed engines even while the root is active; only registry deletion waits for release.
    // At most one short-lived observer per owner, no polling/TTL, global owner map, permanent waiting thread,
    // or unbounded executor queue. A blocked finish listener blocks only its OWN cleanup, not another run.
    workerRunning = true;
    Thread worker = new Thread( this::drain, "PdiAction metrics release " + rootId );
    worker.setDaemon( true );
    worker.start();
  }

  private void drain() {
    try {
      while ( true ) {
        Completion completion;
        Runnable barrier;
        synchronized ( this ) {
          if ( abandoned ) {
            return;
          }
          completion = ready.pollFirst();
          if ( completion == null ) {
            dispose();
            return;
          }
          barrier = completion.barrier;
        }
        // Never hold the owner lock while taking an engine listener monitor: callbacks take these in reverse order.
        // Capture under the owner lock: abandon may clear the token while this barrier is in flight.
        barrier.run();
        synchronized ( this ) {
          // Engine listeners can retain the token after draining; never leave its engine-capturing closure there.
          completion.barrier = null;
          if ( !abandoned ) {
            recordCompletion( completion );
          }
        }
      }
    } catch ( RuntimeException e ) {
      log.warn( "Unable to release scheduled execution metrics", e );
      abandon();
    } finally {
      synchronized ( this ) {
        workerRunning = false;
        schedule();
      }
    }
  }

  /** Called with the owner lock held, after the engine listener barrier. */
  private void recordCompletion( Completion completion ) {
    pending.remove( completion );
    pendingByChannel.compute( completion.id, ( id, count ) -> count == 1 ? null : count - 1 );
    Set<Completion> siblings = synchronousChildren.get( completion.synchronousParent );
    if ( siblings != null ) {
      siblings.remove( completion );
      if ( siblings.isEmpty() ) {
        synchronousChildren.remove( completion.synchronousParent );
      }
    }
    // Removing one token and adding at most one certificate cannot increase the retained-state bound.
    completed.add( completion.id );
    certifySynchronousChildren( completion.id );
  }

  private void dispose() {
    if ( release == null || !pending.isEmpty() || !initializing.isEmpty() ) {
      return;
    }
    Consumer<Set<String>> cleanup = release;
    Set<String> channels = new HashSet<>( completed );
    abandon();
    cleanup.accept( channels );
  }

  private void certifySynchronousChildren( String parentId ) {
    // A historical certificate is not a barrier for another active engine reusing the same channel.
    if ( !completed.contains( parentId ) || pendingByChannel.containsKey( parentId ) ) {
      return;
    }
    Set<Completion> children = synchronousChildren.remove( parentId );
    if ( children != null ) {
      for ( Completion completion : children ) {
        if ( !completion.called ) {
          completion.called = true;
          ready.addLast( completion );
        }
      }
    }
  }

  private static ScheduledExecutionMetrics owner( Job job ) {
    if ( job == null ) {
      return null;
    }
    ScheduledExecutionMetrics scope = owner( job.getDelegationListeners() );
    if ( scope == null ) {
      scope = owner( job.getParentJob() );
    }
    return scope == null ? owner( job.getParentTrans() ) : scope;
  }

  private static ScheduledExecutionMetrics owner( Trans trans ) {
    if ( trans == null ) {
      return null;
    }
    ScheduledExecutionMetrics scope = owner( trans.getDelegationListeners() );
    if ( scope == null ) {
      scope = owner( trans.getParentTrans() );
    }
    return scope == null ? owner( trans.getParentJob() ) : scope;
  }

  private static ScheduledExecutionMetrics owner( List<DelegationListener> listeners ) {
    for ( DelegationListener listener : listeners ) {
      if ( listener instanceof ScheduledExecutionMetrics ) {
        return (ScheduledExecutionMetrics) listener;
      }
    }
    return null;
  }

  private static ScheduledExecutionMetrics owner( Object object ) {
    if ( object instanceof Trans ) {
      return owner( (Trans) object );
    }
    if ( object instanceof Job ) {
      return owner( (Job) object );
    }
    if ( object instanceof StepInitThread ) {
      return owner( ( (StepInitThread) object ).getCombi().step.getTrans() );
    }
    return null;
  }

  private synchronized void observeInitialization( KettleExtensionPoint point, StepInitThread init ) {
    if ( abandoned ) {
      return;
    }
    if ( point == KettleExtensionPoint.StepBeforeInitialize ) {
      if ( initializing.size() >= MAX_TRACKED_CHANNELS ) {
        abandon();
      } else {
        initializing.add( init );
      }
    } else {
      // The after-initialization hook follows a successful join. An interrupted init join must retain ownership.
      // The engine has no terminal callback for interrupted joins, so no timeout can safely replace that barrier.
      initializing.remove( init );
      dispose();
    }
  }

  private static class Completion {
    private final String id;
    private Runnable barrier;
    private boolean called;
    private final String synchronousParent;

    Completion( String id, Runnable barrier, String synchronousParent ) {
      this.id = id;
      this.barrier = barrier;
      this.synchronousParent = synchronousParent;
    }
  }

  /** Explicit class loading is necessary: the server plugin need not be visible to Kettle's class loader. */
  // Plugin identity is inherited metadata; the executable callback must not participate in equality.
  @SuppressWarnings( "java:S2160" )
  private static class ObserverPlugin extends Plugin implements ClassLoadingPluginInterface {
    private final ExtensionPointInterface observer;

    ObserverPlugin( String id, KettleExtensionPoint point ) {
      super( new String[] { id }, ExtensionPointPluginType.class, ExtensionPointInterface.class, "", point.id,
        "Scheduled execution metrics ownership", null, false, false, Collections.emptyMap(),
        Collections.emptyList(), null, null );
      observer = ( channel, object ) -> {
        try {
          observe( point, object );
        } catch ( RuntimeException e ) {
          ScheduledExecutionMetrics scope = owner( object );
          if ( scope != null ) {
            scope.abandon();
            scope.log.warn( "Retaining metrics: scheduled execution observer failed", e );
          }
        }
      };
    }

    @Override public <T> T loadClass( Class<T> type ) {
      return type.cast( observer );
    }

    @Override public ClassLoader getClassLoader() {
      return ScheduledExecutionMetrics.class.getClassLoader();
    }

    private static void observe( KettleExtensionPoint point, Object object ) {
      ScheduledExecutionMetrics scope = owner( object );
      if ( scope == null ) {
        return;
      }
      if ( object instanceof Trans ) {
        scope.track( (Trans) object );
      } else if ( object instanceof Job ) {
        scope.track( (Job) object );
      } else if ( object instanceof StepInitThread ) {
        scope.observeInitialization( point, (StepInitThread) object );
      }
    }
  }
}