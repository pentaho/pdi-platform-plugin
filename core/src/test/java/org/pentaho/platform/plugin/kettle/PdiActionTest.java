/*! ******************************************************************************
 *
 * Pentaho
 *
 * Copyright (C) 2024 - 2026 by Pentaho Canada Inc. : http://www.pentaho.com
 *
 * Use of this software is governed by the Business Source License included
 * in the LICENSE.TXT file.
 *
 * Change Date: 2030-06-15
 ******************************************************************************/



package org.pentaho.platform.plugin.kettle;

import org.apache.commons.io.FileUtils;
import org.apache.commons.logging.Log;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.Rule;
import org.junit.rules.TemporaryFolder;
import org.pentaho.commons.connection.IPentahoResultSet;
import org.pentaho.commons.connection.memory.MemoryMetaData;
import org.pentaho.commons.connection.memory.MemoryResultSet;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.Result;
import org.pentaho.di.core.logging.LogLevel;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LoggingObject;
import org.pentaho.di.core.logging.LoggingObjectType;
import org.pentaho.di.core.logging.LoggingRegistry;
import org.pentaho.di.core.logging.MetricsRegistry;
import org.pentaho.di.core.metrics.MetricsSnapshotInterface;
import org.pentaho.di.core.variables.VariableSpace;
import org.pentaho.di.core.variables.Variables;
import org.pentaho.di.job.Job;
import org.pentaho.di.core.parameters.NamedParams;
import org.pentaho.di.core.bowl.Bowl;
import org.pentaho.di.job.JobExecutionConfiguration;
import org.pentaho.di.job.JobMeta;
import org.pentaho.di.job.JobHopMeta;
import org.pentaho.di.job.entries.special.JobEntrySpecial;
import org.pentaho.di.job.entries.trans.JobEntryTrans;
import org.pentaho.di.job.entries.job.JobEntryJob;
import org.pentaho.di.job.entries.job.JobEntryJobRunner;
import org.pentaho.di.job.entry.JobEntryCopy;
import org.pentaho.di.repository.Repository;
import org.pentaho.di.repository.filerep.KettleFileRepositoryMeta;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransExecutionConfiguration;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.dummytrans.DummyTransMeta;
import org.pentaho.platform.api.engine.ActionExecutionException;
import org.pentaho.platform.api.engine.IAuthorizationPolicy;
import org.pentaho.platform.api.engine.IPentahoSession;
import org.pentaho.platform.api.engine.ISolutionEngine;
import org.pentaho.platform.api.engine.IUserRoleListService;
import org.pentaho.platform.api.repository2.unified.IUnifiedRepository;
import org.pentaho.platform.api.scheduler2.IScheduler;
import org.pentaho.platform.api.scheduler2.SchedulerException;
import org.pentaho.platform.engine.core.system.PathBasedSystemSettings;
import org.pentaho.platform.engine.core.system.PentahoSessionHolder;
import org.pentaho.platform.engine.core.system.StandaloneSession;
import org.pentaho.platform.engine.core.system.boot.PlatformInitializationException;
import org.pentaho.platform.engine.security.SecurityHelper;
import org.pentaho.platform.engine.services.solution.SolutionEngine;
import org.pentaho.platform.plugin.kettle.security.policy.rolebased.actions.RepositoryExecuteAction;
import org.pentaho.platform.repository2.unified.fs.FileSystemBackedUnifiedRepository;
import org.pentaho.platform.scheduler2.quartz.QuartzScheduler;
import org.pentaho.test.platform.engine.core.MicroPlatform;
import org.springframework.security.core.userdetails.UserDetailsService;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class PdiActionTest {

  private static final String TEST_LOG_LEVEL_PARAM = "Rowlevel";
  private static final String TEST_TRUE_BOOLEAN_PARAM = "true";
  private static final String TEST_FALSE_BOOLEAN_PARAM = "false";
  private static final String TEST_START_COPY_NAME_PARAM = "startCopyName";

  private QuartzScheduler scheduler;

  private final List<String> metricsTestChannels = new ArrayList<>();

  @Rule public TemporaryFolder metricsFiles = new TemporaryFolder();

  public static final String SESSION_PRINCIPAL = "SECURITY_PRINCIPAL";

  private String TEST_USER = "TestUser";

  private static final String SOLUTION_REPOSITORY = "target/test-classes/solution";

  MicroPlatform mp = new MicroPlatform( SOLUTION_REPOSITORY );

  @Before
  public void init() throws Exception {
    System.setProperty( "java.naming.factory.initial", "org.osjava.sj.SimpleContextFactory" );
    System.setProperty( "org.osjava.sj.root", SOLUTION_REPOSITORY );
    System.setProperty( "org.osjava.sj.delimiter", "/" );
    System.setProperty( "PENTAHO_SYS_CFG_PATH", new File( SOLUTION_REPOSITORY + "/pentaho.xml" ).getAbsolutePath() );
    System.setProperty( "KETTLE_PLUGIN_BASE_FOLDERS", new File( "target/test-classes/kettle-plugins" ).getAbsolutePath() );

    KettleEnvironment.init( false );

    IPentahoSession session = new StandaloneSession();
    PentahoSessionHolder.setSession( session );

    scheduler = new QuartzScheduler();
    scheduler.start();

    mp.define( IUserRoleListService.class, StubUserRoleListService.class );
    mp.define( UserDetailsService.class, StubUserDetailService.class );
    mp.defineInstance( IAuthorizationPolicy.class, new TestAuthorizationPolicy() );
    mp.setSettingsProvider( new PathBasedSystemSettings() );
    mp.defineInstance( IScheduler.class, scheduler );

    mp.define( ISolutionEngine.class, SolutionEngine.class );
    FileSystemBackedUnifiedRepository repo =  new FileSystemBackedUnifiedRepository( SOLUTION_REPOSITORY );
    mp.defineInstance(  IUnifiedRepository.class, repo );

    mp.start();

    SecurityHelper.getInstance().becomeUser( TEST_USER );
  }

  @After
  public void tearDown() {
    for ( String channel : metricsTestChannels ) {
      MetricsRegistry.getInstance().getSnapshotLists().remove( channel );
      MetricsRegistry.getInstance().getSnapshotMaps().remove( channel );
      LoggingRegistry.getInstance().removeIncludingChildren( channel );
    }
    mp.stop();
    // This test initializes the shared Kettle environment in @Before; clean it up here so later tests do not inherit
    // stale plugin registration state from this JVM.
    KettleEnvironment.reset();
    FileUtils.deleteQuietly( new File( "testTransformationVariableOverrides.out.txt" ) );
  }

  @Test
  public void testExecuteClearsRepositoryBowlCache() throws Exception {
    PdiAction action = getSpyPdiAction();
    Repository repository = mock( Repository.class );
    Bowl bowl = mock( Bowl.class );

    doNothing().when( action ).validate();
    doReturn( repository ).when( action ).connectToRepository();
    doNothing().when( action ).executeTransformation( repository );
    doReturn( bowl ).when( repository ).getBowl();

    action.setTransformation( "dummy.ktr" );
    action.execute();

    verify( repository ).getBowl();
    verify( bowl ).clearCache();
    verify( action ).executeTransformation( repository );
    verify( repository ).disconnect();
  }

  @Test
  public void testTransformationReleasesOnlyOwnedMetricsAfterWaitAndCleanup() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    String child = metricsChannel( LoggingObjectType.STEP, root );
    String grandchild = metricsChannel( LoggingObjectType.GENERAL, child );
    String unrelated = metricsChannel( LoggingObjectType.TRANS, null );
    Object metadata = LoggingRegistry.getInstance().getLoggingObject( child );
    String logText = KettleLogStore.getAppender().getBuffer( root, true ).toString();
    Trans trans = metricsTrans( root );
    PdiAction action = metricsTransAction( trans );
    doAnswer( invocation -> {
      assertMetrics( true, root, child, grandchild );
      return null;
    } ).when( trans ).waitUntilFinished();
    doAnswer( invocation -> {
      assertMetrics( true, root, child, grandchild );
      return null;
    } ).when( trans ).cleanup();

    action.execute();

    assertMetrics( false, root, child, grandchild );
    assertMetrics( true, unrelated );
    assertSame( metadata, LoggingRegistry.getInstance().getLoggingObject( child ) );
    assertEquals( logText, KettleLogStore.getAppender().getBuffer( root, true ).toString() );
    assertTrue( action.getLog().contains( root ) );
    assertEquals( "Finished", action.getStatus() );
    assertEquals( 0, action.getResult() );
  }

  @Test
  public void testJobReleasesMetricsAfterThreadExit() throws Exception {
    String root = metricsChannel( LoggingObjectType.JOB, null );
    String child = metricsChannel( LoggingObjectType.JOBENTRY, root );
    Job job = metricsJob( root );
    PdiAction action = metricsJobAction( job );
    doAnswer( invocation -> {
      assertMetrics( true, root, child );
      return null;
    } ).when( job ).waitUntilFinished();

    action.execute();

    assertMetrics( false, root, child );
    assertNotNull( LoggingRegistry.getInstance().getLoggingObject( child ) );
    assertTrue( action.getLog().contains( root ) );
    assertEquals( "Finished", action.getStatus() );
    assertEquals( 0, action.getResult() );
  }

  @Test
  public void testMissingMetricsObserversRetainMetricsWhileInitializerOutlivesRootWait() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    String step = metricsChannel( LoggingObjectType.STEP, root );
    String unrelated = metricsChannel( LoggingObjectType.TRANS, null );
    Object rootSnapshots = MetricsRegistry.getInstance().getSnapshotLists().get( root );
    Object stepSnapshots = MetricsRegistry.getInstance().getSnapshotLists().get( step );
    AtomicReference<Object> observedRootSnapshots = new AtomicReference<>();
    AtomicReference<Object> observedStepSnapshots = new AtomicReference<>();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    CountDownLatch entered = new CountDownLatch( 1 );
    CountDownLatch finish = new CountDownLatch( 1 );
    org.pentaho.di.trans.step.StepMetaDataCombi combi = new org.pentaho.di.trans.step.StepMetaDataCombi();
    combi.step = mock( org.pentaho.di.trans.step.StepInterface.class );
    combi.data = mock( org.pentaho.di.trans.step.StepDataInterface.class );
    doReturn( mock( org.pentaho.di.core.logging.LogChannelInterface.class ) ).when( combi.step ).getLogChannel();
    doAnswer( invocation -> {
      entered.countDown();
      try {
        if ( !finish.await( 30, TimeUnit.SECONDS ) ) {
          throw new IllegalStateException( "Initializer was not released" );
        }
        observedRootSnapshots.set( MetricsRegistry.getInstance().getSnapshotLists().get( root ) );
        observedStepSnapshots.set( MetricsRegistry.getInstance().getSnapshotLists().get( step ) );
        seedMetrics( root );
        seedMetrics( step );
        return true;
      } catch ( Throwable e ) {
        failure.set( e );
        return false;
      }
    } ).when( combi.step ).init( combi.meta, combi.data );
    org.pentaho.di.trans.step.StepInitThread init =
      new org.pentaho.di.trans.step.StepInitThread( combi, null );
    Thread initializer = new Thread( init, "metrics-unjoined-initializer" );
    Trans trans = metricsTrans( root );
    PdiAction action = metricsTransAction( trans );
    doAnswer( invocation -> {
      initializer.start();
      assertTrue( entered.await( 10, TimeUnit.SECONDS ) );
      // Model prepareExecution returning normally after swallowing an interrupted initialization join.
      return null;
    } ).when( trans ).prepareExecution( null );

    try ( org.mockito.MockedStatic<ScheduledExecutionMetrics> observers =
            org.mockito.Mockito.mockStatic( ScheduledExecutionMetrics.class ) ) {
      observers.when( ScheduledExecutionMetrics::install )
        .thenThrow( new org.pentaho.di.core.exception.KettlePluginException( "observer installation failed" ) );
      action.execute();

      verify( trans ).waitUntilFinished();
      verify( trans ).cleanup();
      assertTrue( initializer.isAlive() );
      assertMetrics( true, root, step, unrelated );
      assertEquals( "Finished", action.getStatus() );
      assertEquals( 0, action.getResult() );
    } finally {
      finish.countDown();
      initializer.join( 30000 );
    }
    assertFalse( initializer.isAlive() );
    assertNull( "Initializer failure must reach the test thread", failure.get() );
    assertSame( rootSnapshots, observedRootSnapshots.get() );
    assertSame( stepSnapshots, observedStepSnapshots.get() );
    assertTrue( "Initializer must retain and write its original metrics containers", init.isOk() );
    assertEquals( 2, MetricsRegistry.getInstance().getSnapshotLists().get( root ).size() );
    assertEquals( 2, MetricsRegistry.getInstance().getSnapshotLists().get( step ).size() );
  }

  @Test
  public void testMissingMetricsObserversRetainMetricsWhileChildOutlivesRootJob() throws Exception {
    String root = metricsChannel( LoggingObjectType.JOB, null );
    String entry = metricsChannel( LoggingObjectType.JOBENTRY, root );
    String child = metricsChannel( LoggingObjectType.JOB, entry );
    String step = metricsChannel( LoggingObjectType.JOBENTRY, child );
    String unrelated = metricsChannel( LoggingObjectType.TRANS, null );
    Object childSnapshots = MetricsRegistry.getInstance().getSnapshotLists().get( child );
    AtomicReference<Object> observedChildSnapshots = new AtomicReference<>();
    CountDownLatch entered = new CountDownLatch( 1 );
    CountDownLatch finish = new CountDownLatch( 1 );
    AtomicReference<Throwable> failure = new AtomicReference<>();
    Job activeChild = new Job() {
      @Override public void run() {
        try {
          entered.countDown();
          if ( !finish.await( 30, TimeUnit.SECONDS ) ) {
            throw new IllegalStateException( "Child job was not released" );
          }
          observedChildSnapshots.set( MetricsRegistry.getInstance().getSnapshotLists().get( child ) );
          seedMetrics( child );
          seedMetrics( step );
        } catch ( Throwable e ) {
          failure.set( e );
        }
      }
    };
    Job job = metricsJob( root );
    PdiAction action = metricsJobAction( job );
    doAnswer( invocation -> {
      activeChild.start();
      assertTrue( entered.await( 10, TimeUnit.SECONDS ) );
      return null;
    } ).when( job ).waitUntilFinished();

    try ( org.mockito.MockedStatic<ScheduledExecutionMetrics> observers =
            org.mockito.Mockito.mockStatic( ScheduledExecutionMetrics.class ) ) {
      observers.when( ScheduledExecutionMetrics::install )
        .thenThrow( new org.pentaho.di.core.exception.KettlePluginException( "observer installation failed" ) );
      action.execute();

      assertTrue( activeChild.isAlive() );
      assertMetrics( true, root, entry, child, step, unrelated );
      assertEquals( "Finished", action.getStatus() );
      assertEquals( 0, action.getResult() );
    } finally {
      finish.countDown();
      activeChild.join( 30000 );
    }
    assertFalse( activeChild.isAlive() );
    assertNull( failure.get() );
    assertSame( childSnapshots, observedChildSnapshots.get() );
    assertEquals( 2, MetricsRegistry.getInstance().getSnapshotLists().get( child ).size() );
    assertEquals( 2, MetricsRegistry.getInstance().getSnapshotLists().get( step ).size() );
  }

  @Test
  public void testRealTransformationFinishListenerCanConsumeAndWriteMetricsBeforeRelease() throws Exception {
    PdiAction action = metricsAction();
    TransMeta meta = new TransMeta();
    meta.setName( "metrics-listener-" + UUID.randomUUID() );
    Trans trans = new Trans( meta );
    String root = trans.getLogChannelId();
    metricsTestChannels.add( root );
    seedMetrics( root );
    trans.addTransListener( new org.pentaho.di.trans.TransAdapter() {
      @Override public void transFinished( Trans finished ) {
        assertMetrics( true, root );
        // Models the final metrics persistence consumer/writer, before waitUntilFinished is signalled.
        seedMetrics( root );
      }
    } );
    doReturn( trans ).when( action ).newTrans( meta );
    doAnswer( invocation -> {
      action.executeTransformation( meta );
      return null;
    } ).when( action ).executeTransformation( (Repository) null );
    action.setTransformation( "metrics.ktr" );

    action.execute();

    assertMetrics( false, root );
  }

  @Test
  public void testTransformationCleanupFailureStillReleasesMetrics() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    Trans trans = metricsTrans( root );
    PdiAction action = metricsTransAction( trans );
    doThrow( new IllegalStateException( "cleanup failed after wait" ) ).when( trans ).cleanup();

    assertExecutionFails( action );

    assertMetrics( false, root );
  }

  @Test
  public void testRealJobFinishListenerCanConsumeAndWriteMetricsBeforeRelease() throws Exception {
    PdiAction action = getSpyPdiAction();
    CountDownLatch cleaned = metricsCleanupLatch( action );
    action.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    action.setDirectory( SOLUTION_REPOSITORY );
    action.setJob( "/org/pentaho/platform/plugin/kettle/PdiActionTest_testJobPaths.kjb" );
    action.setGatheringMetrics( "true" );
    doAnswer( invocation -> {
      Job job = new Job( invocation.getArgument( 0 ), invocation.getArgument( 1 ) );
      String root = job.getLogChannelId();
      metricsTestChannels.add( root );
      seedMetrics( root );
      job.addJobListener( new org.pentaho.di.job.JobListener() {
        @Override public void jobStarted( Job started ) {
          assertMetrics( true, root );
        }

        @Override public void jobFinished( Job finished ) {
          assertMetrics( true, root );
          seedMetrics( root );
        }
      } );
      return job;
    } ).when( action ).newJob( org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any() );

    action.execute();

    assertTrue( "Nested cleanup must complete", cleaned.await( 10, TimeUnit.SECONDS ) );
    assertMetrics( false, action.localJob.getLogChannelId() );
    assertFalse( action.localJob.isAlive() );
  }

  @Test
  public void testJobResultFailureRetainsMetricsWithoutParallelJoinOutcome() throws Exception {
    String root = metricsChannel( LoggingObjectType.JOB, null );
    Job job = metricsJob( root );
    PdiAction action = metricsJobAction( job );
    doThrow( new IllegalStateException( "result failed after wait" ) ).when( job ).getResult();

    assertExecutionFails( action );

    assertMetrics( true, root );
  }

  @Test
  public void testTransformationInterruptedWaitPreservesMetricsEvenWhenFinishedFlagIsSet() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    String child = metricsChannel( LoggingObjectType.STEP, root );
    Trans trans = metricsTrans( root );
    PdiAction action = metricsTransAction( trans );
    doReturn( true ).when( trans ).isFinished();
    doThrow( new RuntimeException( new InterruptedException( "wait interrupted" ) ) )
      .when( trans ).waitUntilFinished();

    assertExecutionFails( action );

    assertMetrics( true, root, child );
  }

  @Test
  public void testJobFailedWaitPreservesMetrics() throws Exception {
    String root = metricsChannel( LoggingObjectType.JOB, null );
    Job job = metricsJob( root );
    PdiAction action = metricsJobAction( job );
    doReturn( true ).when( job ).isFinished();
    doThrow( new IllegalStateException( "wait failed" ) ).when( job ).waitUntilFinished();

    assertExecutionFails( action );

    assertMetrics( true, root );
  }

  @Test
  public void testJobEarlyWaitReturnDoesNotReleaseLiveThreadMetrics() throws Exception {
    String root = metricsChannel( LoggingObjectType.JOB, null );
    CountDownLatch release = new CountDownLatch( 1 );
    Job job = new Job() {
      @Override public void run() {
        try {
          release.await( 30, TimeUnit.SECONDS );
        } catch ( InterruptedException e ) {
          Thread.currentThread().interrupt();
        }
      }
      @Override public String getLogChannelId() { return root; }
      @Override public Result getResult() { return new Result(); }
      @Override public void waitUntilFinished() {
        // Model an early wait return while the job thread is still blocked on release.
      }
    };
    PdiAction action = metricsJobAction( job );
    try {
      action.execute();
      assertTrue( job.isAlive() );
      assertMetrics( true, root );
    } finally {
      release.countDown();
      job.join( 30000 );
    }
    assertFalse( job.isAlive() );
  }

  @Test
  public void testTransformationPartialStartFailurePreservesMetrics() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    Trans trans = metricsTrans( root );
    PdiAction action = metricsTransAction( trans );
    doThrow( new IllegalStateException( "some steps may have started" ) ).when( trans ).startThreads();

    assertExecutionFails( action );

    assertMetrics( true, root );
  }

  @Test
  public void testJobPartialStartFailurePreservesMetrics() throws Exception {
    String root = metricsChannel( LoggingObjectType.JOB, null );
    Job job = metricsJob( root );
    PdiAction action = metricsJobAction( job );
    doThrow( new IllegalStateException( "start failed" ) ).when( job ).start();

    assertExecutionFails( action );

    assertMetrics( true, root );
  }

  @Test
  public void testTransformationPreparationFailureRetainsPotentialInitializationWriters() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    Trans trans = metricsTrans( root );
    PdiAction action = metricsTransAction( trans );
    doThrow( new RuntimeException( new InterruptedException( "init join interrupted" ) ) )
      .when( trans ).prepareExecution( null );

    action.execute(); // Preparation failures are intentionally swallowed by PdiAction.

    assertMetrics( true, root );
    assertFalse( action.isExecutionSuccessful() );
  }

  @Test
  public void testTransformationPreparedButNeverStartedReleasesMetrics() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    Trans trans = metricsTrans( root );
    PdiAction action = metricsTransAction( trans );
    action.setMonitorStep( "monitor" );
    doThrow( new org.pentaho.di.core.exception.KettleStepException( "listener setup failed" ) )
      .when( action ).registerAsStepListener( "monitor", trans );

    assertExecutionFails( action );

    assertMetrics( false, root );
  }

  @Test
  public void testPreStartFailureRetainsMetricsWhenInitializationJoinMayHaveBeenInterrupted() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    Trans trans = metricsTrans( root );
    doReturn( Arrays.asList( new org.pentaho.di.trans.step.StepMetaDataCombi() ) ).when( trans ).getSteps();
    PdiAction action = metricsTransAction( trans );
    action.setMonitorStep( "monitor" );
    doThrow( new org.pentaho.di.core.exception.KettleStepException( "listener setup failed" ) )
      .when( action ).registerAsStepListener( "monitor", trans );

    assertExecutionFails( action );

    assertMetrics( true, root );
  }

  @Test
  public void testNestedExecutionBranchIsRetainedWithoutItsOwnCompletionBarrier() {
    for ( LoggingObjectType nestedType : Arrays.asList( LoggingObjectType.JOB, LoggingObjectType.TRANS ) ) {
      String root = metricsChannel( LoggingObjectType.JOB, null );
      String entry = metricsChannel( LoggingObjectType.JOBENTRY, root );
      String nested = metricsChannel( nestedType, entry );
      String nestedChild = metricsChannel( LoggingObjectType.STEP, nested );
      String sibling = metricsChannel( LoggingObjectType.JOBENTRY, root );

      new PdiAction().removeExecutionMetrics( root );

      assertMetrics( false, root, sibling );
      assertMetrics( true, entry, nested, nestedChild );
      // Late writers still see the original containers, rather than recreating discarded entries.
      MetricsRegistry.getInstance().getSnapshotList( nestedChild ).add( mock( MetricsSnapshotInterface.class ) );
      assertEquals( 2, MetricsRegistry.getInstance().getSnapshotLists().get( nestedChild ).size() );
    }
  }

  @Test
  public void testCompletedEngineChainUsesOnlyRootDescendantLookup() {
    String root = metricsChannel( LoggingObjectType.JOB, null );
    String child = metricsChannel( LoggingObjectType.JOB, root );
    String grandchild = metricsChannel( LoggingObjectType.TRANS, child );
    String step = metricsChannel( LoggingObjectType.STEP, grandchild );
    String unrelated = metricsChannel( LoggingObjectType.TRANS, null );
    LoggingRegistry registry = spy( LoggingRegistry.getInstance() );

    try ( org.mockito.MockedStatic<LoggingRegistry> logging =
            org.mockito.Mockito.mockStatic( LoggingRegistry.class ) ) {
      logging.when( LoggingRegistry::getInstance ).thenReturn( registry );

      new PdiAction().removeExecutionMetrics( root,
        new java.util.HashSet<>( Arrays.asList( root, child, grandchild ) ) );

      verify( registry ).getLogChannelChildren( root );
      verify( registry, org.mockito.Mockito.never() ).getLogChannelChildren( child );
      verify( registry, org.mockito.Mockito.never() ).getLogChannelChildren( grandchild );
      assertMetrics( false, root, child, grandchild, step );
      assertMetrics( true, unrelated );
    }
  }

  @Test
  public void testDisconnectedCompletedEngineStillReleasesItsDescendantMetrics() {
    String root = metricsChannel( LoggingObjectType.JOB, null );
    String rootChild = metricsChannel( LoggingObjectType.JOBENTRY, root );
    String disconnected = metricsChannel( LoggingObjectType.TRANS, null );
    String step = metricsChannel( LoggingObjectType.STEP, disconnected );
    String detail = metricsChannel( LoggingObjectType.GENERAL, step );
    String unrelated = metricsChannel( LoggingObjectType.TRANS, null );
    LoggingRegistry registry = spy( LoggingRegistry.getInstance() );

    try ( org.mockito.MockedStatic<LoggingRegistry> logging =
            org.mockito.Mockito.mockStatic( LoggingRegistry.class ) ) {
      logging.when( LoggingRegistry::getInstance ).thenReturn( registry );

      new PdiAction().removeExecutionMetrics( root,
        new java.util.HashSet<>( Arrays.asList( root, disconnected ) ) );

      verify( registry ).getLogChannelChildren( root );
      verify( registry ).getLogChannelChildren( disconnected );
      assertMetrics( false, root, rootChild, disconnected, step, detail );
      assertMetrics( true, unrelated );
    }
  }

  @Test
  public void testCompletedRootIsNotExpandedAgainWhenDescendantsExcludeRoot() {
    String root = metricsChannel( LoggingObjectType.JOB, null );
    String child = metricsChannel( LoggingObjectType.TRANS, root );
    String step = metricsChannel( LoggingObjectType.STEP, child );
    String unrelated = metricsChannel( LoggingObjectType.TRANS, null );
    LoggingRegistry registry = spy( LoggingRegistry.getInstance() );
    doReturn( Arrays.asList( child, step ) ).when( registry ).getLogChannelChildren( root );

    try ( org.mockito.MockedStatic<LoggingRegistry> logging =
            org.mockito.Mockito.mockStatic( LoggingRegistry.class ) ) {
      logging.when( LoggingRegistry::getInstance ).thenReturn( registry );

      new PdiAction().removeExecutionMetrics( root,
        new java.util.HashSet<>( Arrays.asList( root, child ) ) );

      verify( registry ).getLogChannelChildren( root );
      verify( registry, org.mockito.Mockito.never() ).getLogChannelChildren( child );
      assertMetrics( false, root, child, step );
      assertMetrics( true, unrelated );
    }
  }

  @Test
  public void testMissingLoggingMetadataStillReleasesRootMetrics() {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    LoggingRegistry.getInstance().removeIncludingChildren( root );

    new PdiAction().removeExecutionMetrics( root );

    assertMetrics( false, root );
  }

  @Test
  public void testNullRootDoesNotAffectOtherMetrics() {
    String unrelated = metricsChannel( LoggingObjectType.TRANS, null );

    new PdiAction().removeExecutionMetrics( null );

    assertMetrics( true, unrelated );
  }

  @Test
  public void testRepeatedActionDoesNotReusePreviousCompletionBarrier() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    PdiAction action = metricsTransAction( metricsTrans( root ) );
    action.execute();
    seedMetrics( root );
    doThrow( new ActionExecutionException( "metadata load failed on next execution" ) )
      .when( action ).executeTransformation( (Repository) null );

    assertExecutionFails( action );

    assertMetrics( true, root );
  }

  @Test
  public void testDisconnectFailureStillReleasesCompletedMetrics() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    PdiAction action = metricsTransAction( metricsTrans( root ) );
    Repository repository = mock( Repository.class );
    doReturn( mock( Bowl.class ) ).when( repository ).getBowl();
    doReturn( repository ).when( action ).connectToRepository();
    doAnswer( invocation -> {
      action.executeTransformation( (Repository) null );
      return null;
    } ).when( action ).executeTransformation( repository );
    doThrow( new IllegalStateException( "disconnect failed" ) ).when( repository ).disconnect();

    assertExecutionFails( action );

    assertMetrics( false, root );
  }

  @Test
  public void testRealNestedJobToTransformationReleasesMetricsIncludingLocalWaitFalse() throws Exception {
    TransMeta transMeta = new TransMeta();
    transMeta.setName( "jbMetricsRegistry-trans-" + UUID.randomUUID() );
    StepMeta dummy = new StepMeta( "Dummy", new DummyTransMeta() );
    dummy.setDraw( true );
    dummy.setLocation( 100, 100 );
    transMeta.addStep( dummy );
    File transFile = metricsFiles.newFile( "metrics.ktr" );
    FileUtils.writeStringToFile( transFile, transMeta.getXML(), "UTF-8" );

    JobMeta nested = startJob( "nested-metrics-job" );
    JobEntryTrans transEntry = new JobEntryTrans( "local-trans" );
    transEntry.setSpecificationMethod( org.pentaho.di.core.ObjectLocationSpecificationMethod.FILENAME );
    transEntry.setFileName( transFile.getAbsolutePath() );
    transEntry.setWaitingToFinish( false ); // Local execution STILL waits; this flag controls the remote path only.
    addJobEntry( nested, new JobEntryCopy( transEntry ) );
    File nestedFile = metricsFiles.newFile( "nested.kjb" );
    FileUtils.writeStringToFile( nestedFile, nested.getXML(), "UTF-8" );

    JobMeta root = startJob( "jbMetricsRegistry-" + UUID.randomUUID() );
    JobEntryJob jobEntry = new JobEntryJob( "local-job" );
    jobEntry.setSpecificationMethod( org.pentaho.di.core.ObjectLocationSpecificationMethod.FILENAME );
    jobEntry.setFileName( nestedFile.getAbsolutePath() );
    addJobEntry( root, new JobEntryCopy( jobEntry ) );
    root.setGatheringMetrics( true );
    PdiAction action = metricsAction();
    CountDownLatch cleaned = metricsCleanupLatch( action );
    doAnswer( invocation -> {
      action.executeJob( root, null );
      return null;
    } ).when( action ).executeJob( (Repository) null );
    action.setJob( "metrics.kjb" );
    AtomicReference<Set<String>> certified = new AtomicReference<>();
    doAnswer( invocation -> {
      Set<String> completed = invocation.getArgument( 1 );
      certified.set( completed );
      assertTrue( "Real nested engines must have been certified", completed.size() >= 3 );
      assertTrue( "Real engine metrics were recorded", completed.stream().anyMatch( channel ->
        MetricsRegistry.getInstance().getSnapshotMaps().containsKey( channel )
          || MetricsRegistry.getInstance().getSnapshotLists().containsKey( channel ) ) );
      invocation.callRealMethod();
      cleaned.countDown();
      return null;
    } ).when( action ).removeExecutionMetrics( org.mockito.ArgumentMatchers.anyString(),
      org.mockito.ArgumentMatchers.anySet() );

    action.execute();

    metricsTestChannels.add( action.localJob.getLogChannelId() );
    assertEquals( 0, action.localJob.getResult().getNrErrors() );
    assertTrue( "Nested cleanup must complete", cleaned.await( 10, TimeUnit.SECONDS ) );
    for ( String channel : certified.get() ) {
      assertMetrics( false, channel );
      assertNotNull( LoggingRegistry.getInstance().getLoggingObject( channel ) );
    }
    for ( String channel : LoggingRegistry.getInstance().getLogChannelChildren( action.localJob.getLogChannelId() ) ) {
      assertMetrics( false, channel );
    }
  }

  @Test
  public void testSequentialTransformationsDropEngineBarriersWhileRootRemainsActive() throws Exception {
    assertSequentialChildrenDrainedBeforeRootRelease( true );
  }

  @Test
  public void testSequentialJobsDropEngineBarriersWhileRootRemainsActive() throws Exception {
    assertSequentialChildrenDrainedBeforeRootRelease( false );
  }

  private void assertSequentialChildrenDrainedBeforeRootRelease( boolean transformations ) throws Exception {
    ScheduledExecutionMetrics.install();
    CountDownLatch rootEntered = new CountDownLatch( 1 );
    CountDownLatch rootFinish = new CountDownLatch( 1 );
    AtomicReference<Throwable> failure = new AtomicReference<>();
    Job root = new Job( null, startJob( "long-lived-owner-" + UUID.randomUUID() ) ) {
      @Override public void run() {
        rootEntered.countDown();
        try {
          if ( !rootFinish.await( 30, TimeUnit.SECONDS ) ) {
            throw new IllegalStateException( "Root job was not released" );
          }
        } catch ( Throwable e ) {
          failure.set( e );
        }
      }
    };
    String rootId = root.getLogChannelId();
    metricsTestChannels.add( rootId );
    seedMetrics( rootId );
    ScheduledExecutionMetrics scope = new ScheduledExecutionMetrics( root, mock( Log.class ) );
    String unrelated = metricsChannel( LoggingObjectType.TRANS, null );
    String unrelatedLog = KettleLogStore.getAppender().getBuffer( unrelated, true ).toString();
    Object unrelatedMetadata = LoggingRegistry.getInstance().getLoggingObject( unrelated );
    Set<String> owned = new java.util.HashSet<>();
    owned.add( rootId );
    root.start();
    try {
      assertTrue( rootEntered.await( 10, TimeUnit.SECONDS ) );
      for ( int i = 0; i < 24; i++ ) {
        CountDownLatch entered = new CountDownLatch( 1 );
        CountDownLatch finish = new CountDownLatch( 1 );
        Runnable lateListener = () -> {
          entered.countDown();
          try {
            assertTrue( finish.await( 10, TimeUnit.SECONDS ) );
          } catch ( Throwable e ) {
            failure.set( e );
          }
        };
        String childId;
        Thread execution;
        if ( transformations ) {
          TransMeta meta = new TransMeta();
          meta.setName( "sequential-trans-" + i + "-" + UUID.randomUUID() );
          Trans child = new Trans( meta, root );
          child.setParentJob( root );
          child.prepareExecution( null );
          // Certify a multi-level single-threaded chain from its asynchronously drained parent, not root release.
          Trans parent = child;
          for ( int depth = 0; depth < 2; depth++ ) {
            TransMeta synchronousMeta = new TransMeta();
            synchronousMeta.setName( "synchronous-" + depth + "-" + UUID.randomUUID() );
            synchronousMeta.setTransformationType( TransMeta.TransformationType.SingleThreaded );
            Trans synchronous = new Trans( synchronousMeta, parent );
            synchronous.setParentTrans( parent );
            synchronous.prepareExecution( null );
            owned.add( synchronous.getLogChannelId() );
            metricsTestChannels.add( synchronous.getLogChannelId() );
            seedMetrics( synchronous.getLogChannelId() );
            parent = synchronous;
          }
          childId = child.getLogChannelId();
          child.addTransListener( new org.pentaho.di.trans.TransAdapter() {
            @Override public void transFinished( Trans trans ) {
              lateListener.run();
              seedMetrics( trans.getLogChannelId() );
            }
          } );
          execution = new Thread( () -> {
            try {
              child.startThreads();
              child.waitUntilFinished();
            } catch ( Throwable e ) {
              failure.set( e );
            }
          } );
        } else {
          Job child = new Job( null, startJob( "sequential-job-" + i + "-" + UUID.randomUUID() ), root );
          child.setParentJob( root );
          scope.jobDelegationStarted( child, new JobExecutionConfiguration() );
          childId = child.getLogChannelId();
          child.addJobListener( new org.pentaho.di.job.JobListener() {
            @Override public void jobStarted( Job job ) {
              // Only the finish callback participates in this late-listener barrier.
            }
            @Override public void jobFinished( Job job ) {
              lateListener.run();
              seedMetrics( job.getLogChannelId() );
            }
          } );
          JobEntryJobRunner runner = new JobEntryJobRunner( child, new Result(), 0, child.getLogChannel() );
          execution = new Thread( () -> {
            try {
              runner.run();
            } catch ( Throwable e ) {
              failure.set( e );
            }
          } );
        }
        owned.add( childId );
        metricsTestChannels.add( childId );
        seedMetrics( childId );
        List<?> tokens;
        synchronized ( scope ) {
          tokens = new ArrayList<>( (Set<?>) metricsField( scope, "pending" ) );
        }
        assertEquals( transformations ? 3 : 1, tokens.size() );
        FutureTask<Thread> drainWorker = observeMetricsDrain( scope );
        execution.start();
        try {
          assertTrue( entered.await( 10, TimeUnit.SECONDS ) );
          synchronized ( scope ) {
            assertFalse( ( (Set<?>) metricsField( scope, "completed" ) ).contains( childId ) );
            assertEquals( tokens.size(), ( (Set<?>) metricsField( scope, "pending" ) ).size() );
          }
          assertMetrics( true, owned.toArray( new String[0] ) );
        } finally {
          finish.countDown();
          execution.join( 10000 );
        }
        assertFalse( execution.isAlive() );
        awaitMetricsDrain( scope, drainWorker );
        synchronized ( scope ) {
          for ( Object token : tokens ) {
            assertNull( "Completed listener tokens must not retain an engine closure", metricsField( token, "barrier" ) );
          }
          Set<String> completed = new java.util.HashSet<>( owned );
          completed.remove( rootId );
          assertEquals( "Only channel IDs survive draining", completed, metricsField( scope, "completed" ) );
          assertNull( metricsField( scope, "release" ) );
          assertEquals( false, metricsField( scope, "abandoned" ) );
        }
        assertTrue( "Root must remain active across sequential children", root.isAlive() );
        assertMetrics( true, owned.toArray( new String[0] ) );
        assertMetrics( true, unrelated );
      }
      rootFinish.countDown();
      root.join( 10000 );
      assertFalse( root.isAlive() );
      assertNull( failure.get() );
      CountDownLatch cleaned = new CountDownLatch( 1 );
      scope.release( completed -> {
        new PdiAction().removeExecutionMetrics( rootId, completed );
        cleaned.countDown();
      } );
      assertTrue( cleaned.await( 10, TimeUnit.SECONDS ) );
      assertMetrics( false, owned.toArray( new String[0] ) );
      assertMetrics( true, unrelated );
      assertSame( unrelatedMetadata, LoggingRegistry.getInstance().getLoggingObject( unrelated ) );
      assertEquals( unrelatedLog, KettleLogStore.getAppender().getBuffer( unrelated, true ).toString() );
      for ( String id : owned ) {
        assertNotNull( LoggingRegistry.getInstance().getLoggingObject( id ) );
      }
    } finally {
      rootFinish.countDown();
      root.join( 10000 );
      scope.abandon();
    }
  }

  private Object metricsField( Object object, String name ) throws Exception {
    java.lang.reflect.Field field = object.getClass().getDeclaredField( name );
    field.setAccessible( true );
    return field.get( object );
  }

  private FutureTask<Thread> observeMetricsDrain( ScheduledExecutionMetrics scope ) throws Exception {
    FutureTask<Thread> worker = new FutureTask<>( Thread::currentThread );
    synchronized ( scope ) {
      for ( Object token : (Set<?>) metricsField( scope, "pending" ) ) {
        java.lang.reflect.Field field = token.getClass().getDeclaredField( "barrier" );
        field.setAccessible( true );
        Runnable barrier = (Runnable) field.get( token );
        assertNotNull( "Pending engine must retain its real completion barrier", barrier );
        field.set( token, (Runnable) () -> {
          // Observe the actual daemon without replacing the real engine/listener barrier.
          worker.run();
          barrier.run();
        } );
      }
    }
    return worker;
  }

  private void awaitMetricsDrain( ScheduledExecutionMetrics scope, FutureTask<Thread> worker ) throws Exception {
    Thread thread = worker.get( 10, TimeUnit.SECONDS );
    thread.join( 10000 );
    assertFalse( "Metrics drain worker must exit before root release", thread.isAlive() );
    synchronized ( scope ) {
      assertTrue( "Completed child engines must be drained before root release",
        ( (Set<?>) metricsField( scope, "pending" ) ).isEmpty() );
      assertEquals( false, metricsField( scope, "workerRunning" ) );
    }
  }

  @Test
  public void testOwnedAsyncTransformationWaitsForLaterListenersAndPreservesUnrelatedRun() throws Exception {
    ScheduledExecutionMetrics.install();
    Job root = new Job( null, startJob( "async-owner-" + UUID.randomUUID() ) );
    metricsTestChannels.add( root.getLogChannelId() );
    ScheduledExecutionMetrics scope = new ScheduledExecutionMetrics( root, mock( Log.class ) );
    TransMeta meta = new TransMeta();
    meta.setName( "serial-mapping-child-" + UUID.randomUUID() );
    Trans child = new Trans( meta, root );
    child.setParentJob( root );
    child.prepareExecution( null ); // Captured through the SAME hook as mappings, without delegation callbacks.
    TransMeta synchronousMeta = new TransMeta();
    synchronousMeta.setName( "synchronous-grandchild-" + UUID.randomUUID() );
    synchronousMeta.setTransformationType( TransMeta.TransformationType.SingleThreaded );
    Trans synchronous = new Trans( synchronousMeta, child );
    synchronous.setParentTrans( child );
    synchronous.prepareExecution( null );
    seedMetrics( root.getLogChannelId() );
    seedMetrics( child.getLogChannelId() );
    seedMetrics( synchronous.getLogChannelId() );
    CountDownLatch entered = new CountDownLatch( 1 );
    CountDownLatch finish = new CountDownLatch( 1 );
    CountDownLatch cleaned = new CountDownLatch( 1 );
    AtomicReference<Throwable> failure = new AtomicReference<>();
    child.addTransListener( new org.pentaho.di.trans.TransAdapter() {
      @Override public void transFinished( Trans trans ) {
        entered.countDown();
        try {
          assertTrue( finish.await( 10, TimeUnit.SECONDS ) );
          assertMetrics( true, root.getLogChannelId(), child.getLogChannelId(), synchronous.getLogChannelId() );
          seedMetrics( child.getLogChannelId() ); // A later consumer/writer must not recreate a removed container.
        } catch ( Throwable e ) {
          failure.set( e );
        }
      }
    } );
    Trans unrelated = new Trans( new TransMeta() );
    unrelated.getTransMeta().setName( "unowned-spoon-run" );
    metricsTestChannels.add( unrelated.getLogChannelId() );
    seedMetrics( unrelated.getLogChannelId() );
    CountDownLatch unrelatedEntered = new CountDownLatch( 1 );
    CountDownLatch unrelatedFinish = new CountDownLatch( 1 );
    unrelated.addTransListener( new org.pentaho.di.trans.TransAdapter() {
      @Override public void transFinished( Trans trans ) {
        unrelatedEntered.countDown();
        try {
          assertTrue( unrelatedFinish.await( 10, TimeUnit.SECONDS ) );
        } catch ( Throwable e ) {
          failure.set( e );
        }
      }
    } );
    Thread unrelatedThread = new Thread( () -> {
      try {
        unrelated.execute( null );
      } catch ( Throwable e ) {
        failure.set( e );
      }
    } );
    Thread thread = new Thread( () -> {
      try {
        child.startThreads();
      } catch ( Throwable e ) {
        failure.set( e );
      }
    } );
    try {
      unrelatedThread.start();
      assertTrue( unrelatedEntered.await( 10, TimeUnit.SECONDS ) );
      thread.start();
      assertTrue( entered.await( 10, TimeUnit.SECONDS ) );
      assertTrue( child.isFinished() ); // Deliberately true while later listeners are STILL running.
      scope.release( completed -> {
        new PdiAction().removeExecutionMetrics( root.getLogChannelId(), completed );
        cleaned.countDown();
      } );
      assertMetrics( true, root.getLogChannelId(), child.getLogChannelId(), unrelated.getLogChannelId() );
      assertEquals( 1, cleaned.getCount() );
      finish.countDown();
      assertTrue( cleaned.await( 10, TimeUnit.SECONDS ) );
      assertMetrics( false, root.getLogChannelId(), child.getLogChannelId(), synchronous.getLogChannelId() );
      assertMetrics( true, unrelated.getLogChannelId() );
      assertTrue( "Unrelated execution remains active", unrelatedThread.isAlive() );
    } finally {
      finish.countDown();
      unrelatedFinish.countDown();
      thread.join( 10000 );
      unrelatedThread.join( 10000 );
      scope.abandon();
    }
    assertNull( failure.get() );
  }

  @Test
  public void testOwnedAsyncJobRunnerWaitsForAllListenersDespiteJobThreadNeverStarting() throws Exception {
    ScheduledExecutionMetrics.install();
    Job root = new Job( null, startJob( "job-owner-" + UUID.randomUUID() ) );
    metricsTestChannels.add( root.getLogChannelId() );
    ScheduledExecutionMetrics scope = new ScheduledExecutionMetrics( root, mock( Log.class ) );
    Job child = new Job( null, startJob( "async-job-child-" + UUID.randomUUID() ), root );
    child.setParentJob( root );
    scope.jobDelegationStarted( child, new JobExecutionConfiguration() );
    seedMetrics( root.getLogChannelId() );
    seedMetrics( child.getLogChannelId() );
    CountDownLatch entered = new CountDownLatch( 1 );
    CountDownLatch finish = new CountDownLatch( 1 );
    CountDownLatch cleaned = new CountDownLatch( 1 );
    AtomicReference<Throwable> failure = new AtomicReference<>();
    child.addJobListener( new org.pentaho.di.job.JobListener() {
      @Override public void jobStarted( Job job ) {
        // Only the finish callback models a consumer that outlives the owner's callback.
      }
      @Override public void jobFinished( Job job ) {
        entered.countDown();
        try {
          assertTrue( finish.await( 10, TimeUnit.SECONDS ) );
          assertMetrics( true, root.getLogChannelId(), child.getLogChannelId() );
          seedMetrics( child.getLogChannelId() );
        } catch ( Throwable e ) {
          failure.set( e );
        }
      }
    } );
    JobEntryJobRunner runner = new JobEntryJobRunner( child, new Result(), 0, child.getLogChannel() );
    Thread thread = new Thread( runner );
    try {
      thread.start();
      assertTrue( entered.await( 10, TimeUnit.SECONDS ) );
      assertFalse( "JobEntryJobRunner never starts the Job Thread", child.isAlive() );
      scope.release( completed -> {
        new PdiAction().removeExecutionMetrics( root.getLogChannelId(), completed );
        cleaned.countDown();
      } );
      assertMetrics( true, root.getLogChannelId(), child.getLogChannelId() );
      assertEquals( 1, cleaned.getCount() );
      finish.countDown();
      assertTrue( cleaned.await( 10, TimeUnit.SECONDS ) );
      assertMetrics( false, root.getLogChannelId(), child.getLogChannelId() );
    } finally {
      finish.countDown();
      thread.join( 10000 );
      scope.abandon();
    }
    assertEquals( 0, child.getResult().getNrErrors() );
    assertNull( failure.get() );
  }

  @Test
  public void testMetricsCleanupExceptionDoesNotReplaceOriginalExecutionFailure() throws Exception {
    String root = metricsChannel( LoggingObjectType.TRANS, null );
    Trans trans = metricsTrans( root );
    PdiAction action = metricsTransAction( trans );
    doThrow( new IllegalArgumentException( "original cleanup failure" ) ).when( trans ).cleanup();
    doThrow( new IllegalStateException( "metrics removal failed" ) ).when( action )
      .removeExecutionMetrics( org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anySet() );
    try {
      action.execute();
      fail( "Expected original execution failure" );
    } catch ( ActionExecutionException e ) {
      assertEquals( "original cleanup failure", e.getCause().getMessage() );
    }
  }

  @Test
  public void testStoppedAndFailedJobsDoNotCertifyPotentiallyUnjoinedParallelBranches() throws Exception {
    for ( boolean stopped : Arrays.asList( true, false ) ) {
      String root = metricsChannel( LoggingObjectType.JOB, null );
      String entry = metricsChannel( LoggingObjectType.JOBENTRY, root );
      Job job = metricsJob( root );
      doReturn( stopped ).when( job ).isStopped();
      if ( !stopped ) {
        doReturn( 1 ).when( job ).getErrors();
      }

      metricsJobAction( job ).execute();

      assertMetrics( true, root, entry );
    }
  }

  @Test
  public void testDistinctAsyncEnginesSharingJobEntryLogChannelRequireBothBarriers() throws Exception {
    ScheduledExecutionMetrics.install();
    Job root = new Job( null, startJob( "shared-channel-owner-" + UUID.randomUUID() ) );
    metricsTestChannels.add( root.getLogChannelId() );
    ScheduledExecutionMetrics scope = new ScheduledExecutionMetrics( root, mock( Log.class ) );
    LogChannel shared = new LogChannel( "shared-job-entry-" + UUID.randomUUID(), root );
    metricsTestChannels.add( shared.getLogChannelId() );
    Trans first = new Trans( new TransMeta(), root );
    first.setParentJob( root );
    first.setLog( shared );
    first.prepareExecution( null );
    Trans second = new Trans( new TransMeta(), root );
    second.setParentJob( root );
    second.setLog( shared );
    second.prepareExecution( null );
    seedMetrics( shared.getLogChannelId() );
    first.startThreads();
    first.waitUntilFinished();
    CountDownLatch entered = new CountDownLatch( 1 );
    CountDownLatch finish = new CountDownLatch( 1 );
    CountDownLatch cleaned = new CountDownLatch( 1 );
    AtomicReference<Throwable> failure = new AtomicReference<>();
    second.addTransListener( new org.pentaho.di.trans.TransAdapter() {
      @Override public void transFinished( Trans trans ) {
        entered.countDown();
        try {
          assertTrue( finish.await( 10, TimeUnit.SECONDS ) );
          assertMetrics( true, shared.getLogChannelId() );
        } catch ( Throwable e ) {
          failure.set( e );
        }
      }
    } );
    Thread thread = new Thread( () -> {
      try {
        second.startThreads();
      } catch ( Throwable e ) {
        failure.set( e );
      }
    } );
    try {
      thread.start();
      assertTrue( entered.await( 10, TimeUnit.SECONDS ) );
      scope.release( completed -> {
        new PdiAction().removeExecutionMetrics( root.getLogChannelId(), completed );
        cleaned.countDown();
      } );
      assertEquals( 1, cleaned.getCount() );
      assertMetrics( true, shared.getLogChannelId() );
      finish.countDown();
      assertTrue( cleaned.await( 10, TimeUnit.SECONDS ) );
      assertMetrics( false, shared.getLogChannelId() );
    } finally {
      finish.countDown();
      thread.join( 10000 );
      scope.abandon();
    }
    assertNull( failure.get() );
  }

  @Test
  public void testUnknownEngineBelowCertifiedParentKeepsItsOwnBranchOnly() {
    String root = metricsChannel( LoggingObjectType.JOB, null );
    String certifiedEntry = metricsChannel( LoggingObjectType.JOBENTRY, root );
    String unknown = metricsChannel( LoggingObjectType.TRANS, certifiedEntry );
    String unknownStep = metricsChannel( LoggingObjectType.STEP, unknown );
    String completedStep = metricsChannel( LoggingObjectType.STEP, certifiedEntry );

    new PdiAction().removeExecutionMetrics( root, new java.util.HashSet<>( Arrays.asList( certifiedEntry ) ) );

    assertMetrics( false, root, certifiedEntry, completedStep );
    assertMetrics( true, unknown, unknownStep );
  }

  @Test
  public void testInitializationJoinAfterChildDrainStillWaitsForRootRelease() throws Exception {
    ScheduledExecutionMetrics.install();
    Trans root = new Trans( new TransMeta() );
    String rootId = root.getLogChannelId();
    metricsTestChannels.add( rootId );
    seedMetrics( rootId );
    ScheduledExecutionMetrics scope = new ScheduledExecutionMetrics( root, mock( Log.class ) );
    TransMeta meta = new TransMeta();
    meta.setName( "drained-before-init-join-" + UUID.randomUUID() );
    Trans child = new Trans( meta, root );
    child.setParentTrans( root );
    child.prepareExecution( null );
    String childId = child.getLogChannelId();
    metricsTestChannels.add( childId );
    seedMetrics( childId );
    org.pentaho.di.trans.step.StepMetaDataCombi combi = new org.pentaho.di.trans.step.StepMetaDataCombi();
    combi.step = mock( org.pentaho.di.trans.step.StepInterface.class );
    doReturn( root ).when( combi.step ).getTrans();
    org.pentaho.di.trans.step.StepInitThread init =
      new org.pentaho.di.trans.step.StepInitThread( combi, root.getLogChannel() );
    try {
      org.pentaho.di.core.extension.ExtensionPointHandler.callExtensionPoint( root.getLogChannel(),
        org.pentaho.di.core.extension.KettleExtensionPoint.StepBeforeInitialize.id, init );
      FutureTask<Thread> drainWorker = observeMetricsDrain( scope );
      child.startThreads();
      child.waitUntilFinished();
      awaitMetricsDrain( scope, drainWorker );
      org.pentaho.di.core.extension.ExtensionPointHandler.callExtensionPoint( root.getLogChannel(),
        org.pentaho.di.core.extension.KettleExtensionPoint.StepAfterInitialize.id, init );
      synchronized ( scope ) {
        assertTrue( ( (Set<?>) metricsField( scope, "initializing" ) ).isEmpty() );
        assertNull( metricsField( scope, "release" ) );
        assertEquals( false, metricsField( scope, "abandoned" ) );
      }
      assertMetrics( true, rootId, childId );
      scope.release( completed -> new PdiAction().removeExecutionMetrics( rootId, completed ) );
      assertMetrics( false, rootId, childId );
    } finally {
      scope.abandon();
    }
  }

  @Test
  public void testUnjoinedInitializationBlocksCleanupWithoutAFalseFinishedBarrier() throws Exception {
    ScheduledExecutionMetrics.install();
    Trans root = new Trans( new TransMeta() );
    metricsTestChannels.add( root.getLogChannelId() );
    ScheduledExecutionMetrics scope = new ScheduledExecutionMetrics( root, mock( Log.class ) );
    org.pentaho.di.trans.step.StepMetaDataCombi combi = new org.pentaho.di.trans.step.StepMetaDataCombi();
    combi.step = mock( org.pentaho.di.trans.step.StepInterface.class );
    doReturn( root ).when( combi.step ).getTrans();
    org.pentaho.di.trans.step.StepInitThread init =
      new org.pentaho.di.trans.step.StepInitThread( combi, root.getLogChannel() );
    seedMetrics( root.getLogChannelId() );
    org.pentaho.di.core.extension.ExtensionPointHandler.callExtensionPoint( root.getLogChannel(),
      org.pentaho.di.core.extension.KettleExtensionPoint.StepBeforeInitialize.id, init );
    CountDownLatch cleaned = new CountDownLatch( 1 );
    scope.release( completed -> {
      new PdiAction().removeExecutionMetrics( root.getLogChannelId(), completed );
      cleaned.countDown();
    } );

    assertEquals( "Missing post-join event cannot certify initialization", 1, cleaned.getCount() );
    assertMetrics( true, root.getLogChannelId() );

    org.pentaho.di.core.extension.ExtensionPointHandler.callExtensionPoint( root.getLogChannel(),
      org.pentaho.di.core.extension.KettleExtensionPoint.StepAfterInitialize.id, init );
    assertTrue( cleaned.await( 10, TimeUnit.SECONDS ) );
    assertMetrics( false, root.getLogChannelId() );
  }

  private JobMeta startJob( String name ) {
    JobMeta meta = new JobMeta();
    meta.setName( name );
    JobEntryCopy start = new JobEntryCopy( new JobEntrySpecial( "START", true, false ) );
    start.setDrawn( true );
    start.setLocation( 100, 100 );
    meta.addJobEntry( start );
    return meta;
  }

  private void addJobEntry( JobMeta meta, JobEntryCopy entry ) {
    entry.setDrawn( true );
    entry.setLocation( 200, 100 );
    meta.addJobEntry( entry );
    JobHopMeta hop = new JobHopMeta( meta.getJobEntry( 0 ), entry );
    hop.setUnconditional( true );
    meta.addJobHop( hop );
  }

  private CountDownLatch metricsCleanupLatch( PdiAction action ) {
    CountDownLatch cleaned = new CountDownLatch( 1 );
    doAnswer( invocation -> {
      invocation.callRealMethod();
      cleaned.countDown();
      return null;
    } ).when( action ).removeExecutionMetrics( org.mockito.ArgumentMatchers.anyString(),
      org.mockito.ArgumentMatchers.anySet() );
    return cleaned;
  }

  private String metricsChannel( LoggingObjectType type, String parentId ) {
    LoggingObject source = new LoggingObject( UUID.randomUUID().toString() );
    source.setObjectType( type );
    if ( parentId != null ) {
      source.setParent( LoggingRegistry.getInstance().getLoggingObject( parentId ) );
    }
    LogChannel logChannel = new LogChannel( source );
    String channel = logChannel.getLogChannelId();
    metricsTestChannels.add( channel );
    logChannel.setLogLevel( LogLevel.BASIC );
    logChannel.logBasic( channel );
    seedMetrics( channel );
    return channel;
  }

  private void seedMetrics( String channel ) {
    MetricsSnapshotInterface snapshot = mock( MetricsSnapshotInterface.class );
    MetricsRegistry.getInstance().getSnapshotList( channel ).add( snapshot );
    MetricsRegistry.getInstance().getSnapshotMap( channel ).put( "test", snapshot );
  }

  private void assertMetrics( boolean present, String... channels ) {
    for ( String channel : channels ) {
      assertEquals( "snapshot list: " + channel, present,
        MetricsRegistry.getInstance().getSnapshotLists().containsKey( channel ) );
      assertEquals( "snapshot map: " + channel, present,
        MetricsRegistry.getInstance().getSnapshotMaps().containsKey( channel ) );
    }
  }

  private Trans metricsTrans( String root ) {
    Trans trans = mock( Trans.class );
    doReturn( root ).when( trans ).getLogChannelId();
    doReturn( "Finished" ).when( trans ).getStatus();
    doReturn( new Result() ).when( trans ).getResult();
    return trans;
  }

  private Job metricsJob( String root ) {
    Job job = mock( Job.class );
    doReturn( root ).when( job ).getLogChannelId();
    doReturn( "Finished" ).when( job ).getStatus();
    doReturn( new Result() ).when( job ).getResult();
    return job;
  }

  private PdiAction metricsTransAction( Trans trans ) throws Exception {
    PdiAction action = metricsAction();
    TransMeta meta = new TransMeta();
    doReturn( trans ).when( action ).newTrans( meta );
    doAnswer( invocation -> {
      action.executeTransformation( meta );
      return null;
    } ).when( action ).executeTransformation( (Repository) null );
    action.setTransformation( "metrics.ktr" );
    return action;
  }

  private PdiAction metricsJobAction( Job job ) throws Exception {
    PdiAction action = metricsAction();
    JobMeta meta = new JobMeta();
    doReturn( job ).when( action ).newJob( null, meta );
    doAnswer( invocation -> {
      action.executeJob( meta, null );
      return null;
    } ).when( action ).executeJob( (Repository) null );
    action.setJob( "metrics.kjb" );
    return action;
  }

  private PdiAction metricsAction() throws Exception {
    PdiAction action = getSpyPdiAction();
    action.setLogger( mock( Log.class ) );
    doNothing().when( action ).validate();
    doReturn( null ).when( action ).connectToRepository();
    return action;
  }

  private void assertExecutionFails( PdiAction action ) throws Exception {
    try {
      action.execute();
      fail( "Expected execution failure" );
    } catch ( Exception expected ) {
      // Inspect metrics after the outer execute finally, not merely after the engine method.
    }
  }

  @Test( expected = Exception.class )
  public void testValidation() throws Exception {
    PdiAction action = getSpyPdiAction();
    action.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    action.execute();
  }

  @Test
  public void testTransformationVariableOverrides() throws Exception {
    Map<String, String> variables = new HashMap<>();
    variables.put( "customVariable", "customVariableValue" );

    String[] args = new String[] { "dummyArg" };

    Map<String, String> overrideParams = new HashMap<>();
    overrideParams.put( "param2", "12" );

    PdiAction action = getSpyPdiAction();
    action.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    action.setArguments( args );
    action.setVariables( variables );
    action.setParameters( overrideParams );
    action.setDirectory( SOLUTION_REPOSITORY );
    action.setTransformation( "/org/pentaho/platform/plugin/kettle/PdiActionTest_testTransformationVariableOverrides.ktr" );
    action.execute();
    assertArrayEquals( args, action.localTrans.getArguments() );
    List<String> lines = FileUtils.readLines( new File( "testTransformationVariableOverrides.out.txt" ) );
    assertTrue( "File \"testTransformationVariableOverrides.out.txt\" should not be empty", lines.size() > 0 );
    String rowData = (String) lines.get( 1 );
    // Columns are as follows:
    // generatedRow|cmdLineArg1|param1|param2|repositoryDirectory|customVariable
    String[] columnData = rowData.split( "\\|" );
    assertEquals( "param1 value is wrong (default value should be in effect)", "param1DefaultValue", columnData[2]
        .trim() );
    assertEquals( "param2 value is wrong (overridden value should be in effect)", 12L, Long.parseLong( columnData[3]
        .trim() ) );

    assertEquals( "The number of rows generated should have equaled the value of param2", 13, lines.size() );

    assertEquals( "customVariable value is wrong", "customVariableValue", columnData[5].trim() );
  }

  @Test
  public void testLoadingFromVariousPaths() throws Exception {
    PdiAction action = getSpyPdiAction();
    action.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    action.setArguments( new String[] { "dummyArg" } );
    action.setDirectory( SOLUTION_REPOSITORY  );
    action.setTransformation( "/org/pentaho/platform/plugin/kettle/PdiActionTest_testLoadingFromVariousPaths.ktr" );
    action.execute();
  }

  @Test( expected = ActionExecutionException.class )
  public void testBadFileThrowsException() throws Exception {
    PdiAction action = getSpyPdiAction();
    action.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    action.setArguments( new String[] { "dummyArg" } );
    action.setDirectory( "/" );
    action.setTransformation( "testBadFileThrowsException.ktr" );
    action.execute();
  }

  @Test
  public void testJobPaths() throws Exception {
    PdiAction component = getSpyPdiAction();
    component.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    component.setDirectory( SOLUTION_REPOSITORY );
    component.setJob( "/org/pentaho/platform/plugin/kettle/PdiActionTest_testJobPaths.kjb" );
    component.execute();
  }

  @Test
  public void testTransformationInjector() throws Exception {

    String[][] columnNames = { { "REGION", "DEPARTMENT", "POSITIONTITLE" } };
    MemoryMetaData metadata = new MemoryMetaData( columnNames, null );

    MemoryResultSet rowsIn = new MemoryResultSet( metadata );
    rowsIn.addRow( new Object[] { "abc", "123", "bogus" } );
    rowsIn.addRow( new Object[] { "region2", "Sales", "bad" } );
    rowsIn.addRow( new Object[] { "Central", "Sales", "test title" } );
    rowsIn.addRow( new Object[] { "Central", "xyz", "bad" } );

    PdiAction component = getSpyPdiAction();
    component.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    component.setDirectory( SOLUTION_REPOSITORY );
    component.setTransformation( "/org/pentaho/platform/plugin/kettle/PdiActionTest_testTransformationInjector.ktr" );
    component.setInjectorRows( rowsIn );
    component.setInjectorStep( "Injector" );
    component.setMonitorStep( "Output" );

    component.execute();

    assertEquals( 1, component.getTransformationOutputRowsCount() );
    assertEquals( 0, component.getTransformationOutputErrorRowsCount() );

    IPentahoResultSet rows = component.getTransformationOutputRows();
    assertNotNull( rows );
    assertEquals( 1, rows.getRowCount() );

    assertEquals( "Central", rows.getValueAt( 0, 0 ) );
    assertEquals( "Sales", rows.getValueAt( 0, 1 ) );
    assertEquals( "test title", rows.getValueAt( 0, 2 ) );
    assertEquals( "Hello, test title", rows.getValueAt( 0, 3 ) );

    rows = component.getTransformationOutputErrorRows();
    assertNotNull( rows );

    String log = component.getLog();
    assertTrue( log.contains( "Injector" ) );
    assertTrue( log.contains( "R=1" ) );
    assertTrue( log.contains( "Filter rows" ) );
    assertTrue( log.contains( "W=1" ) );
    assertTrue( log.contains( "Java Script Value" ) );
    assertTrue( log.contains( "W=1" ) );
    assertTrue( log.contains( "Output" ) );
    assertTrue( log.contains( "W=4" ) );
  }

  @Test
  public void testNoSettings() {
    PdiAction component = getSpyPdiAction();
    component.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    try {
      component.validate();
      fail();
    } catch ( Exception ex ) {
      // ignored
    }
  }

  @Test
  public void testBadSolutionTransformation() {
    PdiAction component = getSpyPdiAction();
    component.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    component.setTransformation( "testBadSolutionTransformation.ktr" );
    try {
      component.validate();
      fail();
    } catch ( Exception ex ) {
      // ignored
    }
  }

  @Test
  public void testBadSolutionJob() {
    PdiAction component = getSpyPdiAction();
    component.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    component.setJob( "testBadSolutionJob.kjb" );
    try {
      component.validate();
      fail();
    } catch ( Exception ex ) {
      // ignored
    }
  }

  @Test
  public void testJobParameterPassing() throws Exception {
    String[] args = new String[] { "dummyArg" };

    Map<String, String> params = new HashMap<>();
    params.put( "firstName", "John" );
    params.put( "lastName", "Doe" );

    // this job will pass these parameters to its underlying transformation
    // the transformation will simply add 'firstName' and 'lastName' into a 'fullName'
    PdiAction component = getSpyPdiAction();
    component.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
    component.setDirectory( SOLUTION_REPOSITORY );
    component.setJob( "/org/pentaho/platform/plugin/kettle/PdiActionTest_testJobParameterPassing.kjb" );
    component.setArguments( args );
    component.setParameters( params );
    component.execute();

    assertArrayEquals( args, component.localJob.getArguments() );
    // 1) check if job execution is successful
    assertEquals( 0, component.getResult() );
    assertEquals( "Finished", component.getStatus() );

    // 2) log scraping: check what the ktr's calculation was for ${first} + ${last} = ${fullName}
    String logScraping =
        component.getLog().substring( component.getLog().indexOf( "${first} + ${last} = ${fullName}" ), component
            .getLog().indexOf( "====================" ) );

    if ( logScraping != null && logScraping.contains( "fullName =" ) ) {
      logScraping = logScraping.substring( logScraping.indexOf( "fullName =" ) );
      logScraping = logScraping.substring( 0, logScraping.indexOf( "\n" ) );
      String fullName = logScraping.replace( "fullName =", "" ).trim();

      assertEquals( "JohnDoe", fullName.trim() );
    }

    // 3) if no exception then the test passes
  }

  @Test
  public void testTransformationInitializationFail() throws Exception {
    try {
      PdiAction action = getSpyPdiAction();
      action.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
      action.setDirectory( SOLUTION_REPOSITORY );
      action.setTransformation( "/org/pentaho/platform/plugin/kettle/PdiActionTest_testTransformationInitializationFail.ktr" );

      action.execute();
    } catch ( Exception e ) {
      e.printStackTrace();
      fail( "Exception is thrown: " + e.getLocalizedMessage() );
    }
  }

  @Test
  public void testTransformationPrepareExecutionFailed() {
    try {
      PdiAction action = getSpyPdiAction();
      action.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
      action.setDirectory( SOLUTION_REPOSITORY );
      action.setTransformation( "/org/pentaho/platform/plugin/kettle/PdiActionTest_testTransformationPrepareExecutionFailed.ktr" );

      action.execute();
      assertTrue( action.isTransPrepareExecutionFailed() );
    } catch ( Exception e ) {
      e.printStackTrace();
      fail( "Exception is thrown: " + e.getLocalizedMessage() );
    }
  }

  @Test
  public void testExecutionSuccessful() {
    try {
      PdiAction action = getSpyPdiAction();
      action.setRepositoryName( KettleFileRepositoryMeta.REPOSITORY_TYPE_ID );
      action.setDirectory( SOLUTION_REPOSITORY );
      action.setTransformation( "/org/pentaho/platform/plugin/kettle/PdiActionTest_testTransformationExecutionFailure.ktr" );

      action.execute();
      assertFalse( action.isExecutionSuccessful() );
    } catch ( Exception e ) {
      e.printStackTrace();
      fail( "Exception is thrown: " + e.getLocalizedMessage() );
    }
  }

  @Test
  public void testSetParamsIntoExecuteConfigInExecuteTrans() throws ActionExecutionException {
    PdiAction action = getSpyPdiAction();
    TransMeta meta = spy( new TransMeta() );
    Trans trans = mock( Trans.class );
    TransExecutionConfiguration transExecutionConfiguration = mock( TransExecutionConfiguration.class );

    doReturn( trans ).when( action ).newTrans( meta );
    doReturn( transExecutionConfiguration ).when( action ).newTransExecutionConfiguration();

    // Let's avoid logging here
    Log log = mock( Log.class );
    action.setLogger( log );
    doReturn( false ).when( log ).isDebugEnabled();

    // SET INITIAL VALUES FOR THE TEST
    //

    // Log level
    action.setLogLevel( TEST_LOG_LEVEL_PARAM );
    meta.setLogLevel( LogLevel.getLogLevelForCode( TEST_LOG_LEVEL_PARAM ) );

    // Clear log
    action.setClearLog( TEST_TRUE_BOOLEAN_PARAM );

    // Safe mode
    action.setRunSafeMode( TEST_FALSE_BOOLEAN_PARAM );
    meta.setSafeModeEnabled( Boolean.parseBoolean( TEST_FALSE_BOOLEAN_PARAM ) );

    // Gather metrics
    action.setGatheringMetrics( TEST_FALSE_BOOLEAN_PARAM );
    meta.setGatheringMetrics( Boolean.parseBoolean( TEST_FALSE_BOOLEAN_PARAM ) );

    // EXECUTE
    //
    action.executeTransformation( meta );

    // VALIDATIONS
    //

    // TransExecutionConfiguration
    verify( transExecutionConfiguration ).setLogLevel( LogLevel.getLogLevelForCode( TEST_LOG_LEVEL_PARAM ) );
    verify( transExecutionConfiguration ).setClearingLog( Boolean.parseBoolean( TEST_TRUE_BOOLEAN_PARAM ) );
    verify( transExecutionConfiguration ).setSafeModeEnabled( Boolean.parseBoolean( TEST_FALSE_BOOLEAN_PARAM ) );
    verify( transExecutionConfiguration ).setGatheringMetrics( Boolean.parseBoolean( TEST_FALSE_BOOLEAN_PARAM ) );
  }

  @Test
  public void testSetParamsIntoExecuteConfigInExecuteJob() throws ActionExecutionException {
    PdiAction action = getSpyPdiAction();
    JobMeta meta = spy( new JobMeta() );
    Repository repository = mock( Repository.class );
    Job job = mock( Job.class );
    JobExecutionConfiguration jobExecutionConfiguration = mock( JobExecutionConfiguration.class );
    Result result = mock( Result.class );

    doReturn( job ).when( action ).newJob( repository, meta );
    doReturn( jobExecutionConfiguration ).when( action ).newJobExecutionConfiguration();
    doReturn( result ).when( job ).getResult();

    // Let's avoid logging here
    Log log = mock( Log.class );
    doReturn( false ).when( log ).isDebugEnabled();
    action.setLogger( log );

    // SET INITIAL VALUES FOR THE TEST
    //

    // Log level
    action.setLogLevel( TEST_LOG_LEVEL_PARAM );
    meta.setLogLevel( LogLevel.getLogLevelForCode( TEST_LOG_LEVEL_PARAM ) );

    // Clear log
    action.setClearLog( TEST_TRUE_BOOLEAN_PARAM );

    // Safe mode
    action.setRunSafeMode( TEST_FALSE_BOOLEAN_PARAM );
    meta.setSafeModeEnabled( Boolean.parseBoolean( TEST_FALSE_BOOLEAN_PARAM ) );

    // Gather metrics
    action.setGatheringMetrics( TEST_FALSE_BOOLEAN_PARAM );
    meta.setGatheringMetrics( Boolean.parseBoolean( TEST_FALSE_BOOLEAN_PARAM ) );

    // The following only apply to Jobs

    // Expanding remote job
    action.setExpandingRemoteJob( TEST_FALSE_BOOLEAN_PARAM );
    // Start copy name
    action.setStartCopyName( TEST_START_COPY_NAME_PARAM );

    // EXECUTE
    //
    action.executeJob( meta, repository );

    // VALIDATIONS
    //

    // Job
    verify( job ).setGatheringMetrics( Boolean.valueOf( TEST_FALSE_BOOLEAN_PARAM ) );
    verify( job ).setLogLevel( LogLevel.getLogLevelForCode( TEST_LOG_LEVEL_PARAM ) );

    // JobExecutionConfiguration
    verify( jobExecutionConfiguration ).setLogLevel( LogLevel.getLogLevelForCode( TEST_LOG_LEVEL_PARAM ) );
    verify( jobExecutionConfiguration ).setClearingLog( Boolean.parseBoolean( TEST_TRUE_BOOLEAN_PARAM ) );
    verify( jobExecutionConfiguration ).setSafeModeEnabled( Boolean.parseBoolean( TEST_FALSE_BOOLEAN_PARAM ) );
    verify( jobExecutionConfiguration ).setGatheringMetrics( Boolean.parseBoolean( TEST_FALSE_BOOLEAN_PARAM ) );

    verify( jobExecutionConfiguration ).setExpandingRemoteJob( Boolean.parseBoolean( TEST_FALSE_BOOLEAN_PARAM ) );
    verify( jobExecutionConfiguration ).setStartCopyName( TEST_START_COPY_NAME_PARAM );
  }

  public class TestAuthorizationPolicy implements IAuthorizationPolicy {

    List<String> allowedActions = new ArrayList<>();

    @Override
    public List<String> getAllowedActions( String arg0 ) {
      allowedActions.add( "org.pentaho.repository.read" );
      allowedActions.add( "org.pentaho.repository.create" );
      return allowedActions;
    }

    @Override
    public boolean isAllowed( String arg0 ) {
      return true;
    }

  }

  public class TestAuthorizationPolicyNoExecute implements IAuthorizationPolicy {

    List<String> allowedActions = new ArrayList<>();

    @Override
    public List<String> getAllowedActions( String arg0 ) {
      allowedActions.add( "org.pentaho.repository.read" );
      allowedActions.add( "org.pentaho.repository.create" );
      return allowedActions;
    }

    @Override
    public boolean isAllowed( String action ) {
      if ( action != null && action.equals( RepositoryExecuteAction.NAME ) ) {
        return false;
      }
      return true;
    }
  }

  /**
   * Returns a PdiAction that does not override any configuration.
   *
   * @return a PdiAction that does not override any configuration
   */
  private PdiAction getSpyPdiAction() {
    return getSpyPdiAction( null, null, null );
  }

  /**
   * Returns a PdiAction that will override the configuration based on the given parameters.
   * Passing a null for any of the configurations, will result in not existing the corresponding property.
   *
   * @param gatherMetrics the value for the Gather Metrics configuration
   * @param safeMode      the value for the Safe Mode configuration
   * @param logLevel      the value for the Log Level configuration
   * @return a PdiAction that will override the configuration based on the given parameters
   */
  private PdiAction getSpyPdiAction( String gatherMetrics, String safeMode, String logLevel ) {
    Properties props = mock( Properties.class );

    if ( null != gatherMetrics ) {
      doReturn( gatherMetrics ).when( props ).getProperty( PdiAction.GATHER_METRICS_PROPERTY );
    }

    if ( null != safeMode ) {
      doReturn( safeMode ).when( props ).getProperty( PdiAction.SAFE_MODE_PROPERTY );
    }

    if ( null != logLevel ) {
      doReturn( logLevel ).when( props ).getProperty( PdiAction.LOG_LEVEL_PROPERTY );
    }

    PdiAction spiedPdiAction = spy( new PdiAction() );
    doReturn( props ).when( spiedPdiAction ).getPluginSettings();

    return spiedPdiAction;
  }

  @Test
  public void testPopulateVariables_nonEmptyValueIsWritten() {
    // When the variables map carries an actual (non-empty) value, it should be written
    // directly to the VariableSpace, overriding whatever was there before.
    PdiAction action = new PdiAction();

    Map<String, String> vars = new HashMap<>();
    vars.put( "project", "explicitValue" );
    action.setVariables( vars );

    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "project", "kettlePropsValue" );

    action.populateVariables( varSpace );

    assertEquals( "explicitValue", varSpace.getVariable( "project" ) );
  }

  @Test
  public void testPopulateVariables_defersToKettlePropertiesWhenNotSet() {
    // When the user did NOT provide a value (varArgs has empty string),
    // the VariableSpace should retain its kettle.properties value.
    PdiAction action = new PdiAction();

    Map<String, String> variablesManifest = new HashMap<>();
    variablesManifest.put( "project", "" );
    action.setVariables( variablesManifest );

    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "project", "kettlePropsValue" );

    action.populateVariables( varSpace );

    // kettle.properties value should be preserved
    assertEquals( "kettlePropsValue", varSpace.getVariable( "project" ) );
  }

  @Test
  public void testPopulateVariables_emptyValue_noEnvironmentDefault_shouldBeBlank() {
    // When the variables manifest has an empty value AND there is no kettle.properties
    // backing (varSpace has no value), populateVariables() must explicitly set the
    // variable to "" so that ${VAR} references resolve to empty string rather than
    // remaining as a literal "${VAR}" placeholder.
    // This covers the Spoon scheduling path where PROJECT_NAME is only in the variables
    // manifest (not a top-level varArgs entry) with an empty value.
    PdiAction action = new PdiAction();

    Map<String, String> variablesManifest = new HashMap<>();
    variablesManifest.put( "PROJECT_NAME", "" );
    action.setVariables( variablesManifest );

    VariableSpace varSpace = new Variables();
    // PROJECT_NAME has no kettle.properties value (not set in varSpace)

    action.populateVariables( varSpace );

    assertEquals( "", varSpace.getVariable( "PROJECT_NAME" ) );
  }

  @RunWith( Parameterized.class )
  public static class DeclaredVariablePrecedenceTest {

    @Parameterized.Parameters( name = "manifest=''{0}'' varArgs=''{1}'' expected=''{2}''" )
    public static Collection<Object[]> data() {
      return Arrays.asList( new Object[][] {
        // empty manifest + non-empty varArgs → varArgs wins
        { "",              "userProvidedValue", "userProvidedValue" },
        // empty manifest + empty varArgs → defer to kettle.properties
        { "",              "",                  "kettlePropsValue"  },
        // non-empty manifest + non-empty varArgs → varArgs takes precedence (processed last)
        { "manifestValue", "userValue",         "userValue"         }
      } );
    }

    private final String manifestValue;
    private final String varArgsValue;
    private final String expected;

    public DeclaredVariablePrecedenceTest( String manifestValue, String varArgsValue, String expected ) {
      this.manifestValue = manifestValue;
      this.varArgsValue = varArgsValue;
      this.expected = expected;
    }

    @Test
    public void testPopulateInputs_declaredVariable_precedence() {
      PdiAction action = new PdiAction();

      Map<String, String> variablesManifest = new HashMap<>();
      variablesManifest.put( "project", manifestValue );
      action.setVariables( variablesManifest );

      Map<String, Object> varArgs = new HashMap<>();
      varArgs.put( "project", varArgsValue );
      action.setVarArgs( varArgs );

      VariableSpace varSpace = new Variables();
      varSpace.setVariable( "project", "kettlePropsValue" );

      NamedParams paramHolder = mock( NamedParams.class );

      action.populateInputs( paramHolder, varSpace );

      assertEquals( expected, varSpace.getVariable( "project" ) );
    }
  }

  @Test
  public void testPopulateInputs_declaredVariable_emptyScheduleValue_noEnvironmentDefault_shouldBeBlank() {
    // BISERVER-15478: A variable referenced in the KJB (so it's in the manifest) but with
    // NO backing value in kettle.properties must be explicitly set to "" when the schedule
    // value is empty. Without this fix, ${PROJECT_NAME} would remain as an unresolved literal.
    PdiAction action = new PdiAction();

    Map<String, String> variablesManifest = new HashMap<>();
    variablesManifest.put( "PROJECT_NAME", "" );
    action.setVariables( variablesManifest );

    Map<String, Object> varArgs = new HashMap<>();
    varArgs.put( "PROJECT_NAME", "" );
    action.setVarArgs( varArgs );

    // No kettle.properties value for PROJECT_NAME — no environment default exists
    VariableSpace varSpace = new Variables();

    NamedParams paramHolder = mock( NamedParams.class );

    action.populateInputs( paramHolder, varSpace );

    // Must be explicitly "" so ${PROJECT_NAME} resolves to empty, not stays as "${PROJECT_NAME}"
    assertEquals( "", varSpace.getVariable( "PROJECT_NAME" ) );
  }

  @Test
  public void testPopulateInputs_undeclaredVariable_shouldApplyVarArgs() {
    // When a variable is NOT declared in the manifest (undeclared), varArgs values
    // should always be applied, regardless of whether they're empty or not.
    PdiAction action = new PdiAction();

    Map<String, String> variablesManifest = new HashMap<>();
    variablesManifest.put( "declaredVar", "manifestValue" );
    action.setVariables( variablesManifest );

    Map<String, Object> varArgs = new HashMap<>();
    varArgs.put( "undeclaredVar", "undeclaredValue" );  // Not in manifest
    action.setVarArgs( varArgs );

    VariableSpace varSpace = new Variables();

    NamedParams paramHolder = mock( NamedParams.class );

    action.populateInputs( paramHolder, varSpace );

    // Undeclared varArgs should be applied
    assertEquals( "undeclaredValue", varSpace.getVariable( "undeclaredVar" ) );
  }

  @Test
  public void testPopulateInputs_undeclaredVariable_nullValue_shouldStillApply() {
    // When a variable is NOT declared in the manifest and varArgs provides a null value,
    // it should still be applied (set to null in the VariableSpace).
    PdiAction action = new PdiAction();

    Map<String, String> variablesManifest = new HashMap<>();
    variablesManifest.put( "declaredVar", "manifestValue" );
    action.setVariables( variablesManifest );

    Map<String, Object> varArgs = new HashMap<>();
    varArgs.put( "undeclaredVar", null );  // Null value for undeclared variable
    action.setVarArgs( varArgs );

    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "undeclaredVar", "existingValue" );

    NamedParams paramHolder = mock( NamedParams.class );

    action.populateInputs( paramHolder, varSpace );

    // Undeclared varArgs with null should clear/set to null
    assertNull( varSpace.getVariable( "undeclaredVar" ) );
  }

  @Test
  public void testPopulateInputs_mixedDeclaredAndUndeclared() {
    // Complex scenario: mix of declared and undeclared variables with various empty/non-empty states.
    PdiAction action = new PdiAction();

    Map<String, String> variablesManifest = new HashMap<>();
    variablesManifest.put( "declared1", "" );           // Empty declared
    variablesManifest.put( "declared2", "manifest2" );  // Non-empty declared
    action.setVariables( variablesManifest );

    Map<String, Object> varArgs = new HashMap<>();
    varArgs.put( "declared1", "varArgs1" );      // Override empty declared with non-empty varArgs
    varArgs.put( "declared2", "" );              // Empty varArgs for non-empty declared
    varArgs.put( "undeclared", "undeclaredVal" ); // Undeclared variable
    action.setVarArgs( varArgs );

    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "declared1", "default1" );
    varSpace.setVariable( "declared2", "default2" );

    NamedParams paramHolder = mock( NamedParams.class );

    action.populateInputs( paramHolder, varSpace );

    // declared1: empty manifest + non-empty varArgs -> varArgs wins
    assertEquals( "varArgs1", varSpace.getVariable( "declared1" ) );
    // declared2: non-empty manifest + empty varArgs -> manifest (set first by populateVariables) then varArgs empty (no change)
    assertEquals( "manifest2", varSpace.getVariable( "declared2" ) );
    // undeclared: always applies from varArgs
    assertEquals( "undeclaredVal", varSpace.getVariable( "undeclared" ) );
  }

  @Test
  public void testPopulateInputs_trackedEmptyVariableUsesKettleProperties() {
    PdiAction action = actionWithLegacyPreference( false );
    action.setVariables( singletonVariable( "VariableTest", "" ) );
    Map<String, Object> varArgs = new HashMap<>();
    varArgs.put( "VariableTest", "" );
    varArgs.put( PdiAction.SCHEDULER_VARIABLE_OVERRIDES_TRACKED, "true" );
    action.setVarArgs( varArgs );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "VariableTest", "/data/current" );

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( "/data/current", varSpace.getVariable( "VariableTest" ) );
  }

  @Test
  public void testPopulateInputs_trackedExplicitOverrideWinsWithLegacyPreference() {
    PdiAction action = actionWithLegacyPreference( true );
    action.setVariables( singletonVariable( "VariableTest", "" ) );
    Map<String, Object> varArgs = new HashMap<>();
    varArgs.put( "VariableTest", "/data/custom" );
    varArgs.put( PdiAction.SCHEDULER_VARIABLE_OVERRIDES_TRACKED, "true" );
    action.setVarArgs( varArgs );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "VariableTest", "/data/current" );

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( "/data/custom", varSpace.getVariable( "VariableTest" ) );
  }

  @Test
  public void testPopulateInputs_legacyScheduleUsesStoredValueByDefault() {
    PdiAction action = actionWithLegacyPreference( false );
    action.setVariables( singletonVariable( "VariableTest", "" ) );
    action.setVarArgs( singletonVarArg( "VariableTest", "/data/stored" ) );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "VariableTest", "/data/current" );

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( "/data/stored", varSpace.getVariable( "VariableTest" ) );
  }

  @Test
  public void testPopulateInputs_legacyPreferenceUsesKettlePropertiesWhenPresent() {
    PdiAction action = actionWithLegacyPreference( true );
    action.setVariables( singletonVariable( "VariableTest", "" ) );
    action.setVarArgs( singletonVarArg( "VariableTest", "/data/stored" ) );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "VariableTest", "/data/current" );

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( "/data/current", varSpace.getVariable( "VariableTest" ) );
  }

  @Test
  public void testPopulateInputs_legacyPreferenceUsesKettlePropertiesWithNonEmptyManifest() {
    PdiAction action = actionWithLegacyPreference( true );
    action.setVariables( singletonVariable( "VariableTest", "/data/stored" ) );
    action.setVarArgs( singletonVarArg( "VariableTest", "/data/stored" ) );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "VariableTest", "/data/current" );

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( "/data/current", varSpace.getVariable( "VariableTest" ) );
  }

  @Test
  public void testPopulateVariables_legacyPreferenceUsesKettlePropertiesWithNonEmptyManifest() {
    PdiAction action = actionWithLegacyPreference( true );
    action.setVariables( singletonVariable( "VariableTest", "/data/stored" ) );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "VariableTest", "/data/current" );

    action.populateVariables( varSpace );

    assertEquals( "/data/current", varSpace.getVariable( "VariableTest" ) );
  }

  @Test
  public void testPopulateInputs_legacyPreferenceFallsBackToStoredValue() {
    PdiAction action = actionWithLegacyPreference( true );
    action.setVariables( singletonVariable( "VariableTest", "" ) );
    action.setVarArgs( singletonVarArg( "VariableTest", "/data/stored" ) );
    VariableSpace varSpace = new Variables();

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( "/data/stored", varSpace.getVariable( "VariableTest" ) );
  }

  @Test
  public void testPopulateVariables_appliesUserSetVariableBeforeMetadataLoad() {
    PdiAction action = actionWithLegacyPreference( false );
    action.setVariables( singletonVariable( "userSetVar", "/user/value" ) );
    VariableSpace varSpace = new Variables();

    action.populateVariables( varSpace );

    assertEquals( "/user/value", varSpace.getVariable( "userSetVar" ) );
  }

  @Test
  public void testPopulateInputs_appliesUserSetVariableAfterMetadataLoad() {
    PdiAction action = actionWithLegacyPreference( false );
    action.setVariables( singletonVariable( "userSetVar", "/user/value" ) );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "userSetVar", "/overridden/by/load" );

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( "/user/value", varSpace.getVariable( "userSetVar" ) );
  }

  @Test
  public void testPopulateInputs_trackingMetadataDoesNotLeakIntoVariableSpace() {
    PdiAction action = actionWithLegacyPreference( false );
    action.setVariables( singletonVariable( PdiAction.SCHEDULER_VARIABLE_OVERRIDES_TRACKED, "true" ) );
    action.setVarArgs( singletonVarArg( PdiAction.SCHEDULER_VARIABLE_OVERRIDES_TRACKED, "true" ) );
    VariableSpace varSpace = new Variables();

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertNull( varSpace.getVariable( PdiAction.SCHEDULER_VARIABLE_OVERRIDES_TRACKED ) );
  }

  @Test
  public void testPopulateInputs_legacySystemPropertyFallback() {
    String propertyName = "KETTLE_SCHEDULE_PREFER_KETTLE_PROPERTIES";
    String originalValue = System.getProperty( propertyName );
    try {
      assertLegacySystemPropertyValue( propertyName, "Y", "/data/current" );
      assertLegacySystemPropertyValue( propertyName, "true", "/data/current" );
      assertLegacySystemPropertyValue( propertyName, "N", "/data/stored" );
    } finally {
      if ( originalValue == null ) {
        System.clearProperty( propertyName );
      } else {
        System.setProperty( propertyName, originalValue );
      }
    }
  }

  @Test
  public void testPopulateInputs_settingsXmlOverridesSystemProperty() {
    String propertyName = "KETTLE_SCHEDULE_PREFER_KETTLE_PROPERTIES";
    String originalValue = System.getProperty( propertyName );
    try {
      System.setProperty( propertyName, "Y" );
      PdiAction action = actionWithLegacyPreference( false );
      action.setVariables( singletonVariable( "VariableTest", "" ) );
      action.setVarArgs( singletonVarArg( "VariableTest", "/data/stored" ) );
      VariableSpace varSpace = new Variables();
      varSpace.setVariable( "VariableTest", "/data/current" );

      action.populateInputs( mock( NamedParams.class ), varSpace );

      assertEquals( "/data/stored", varSpace.getVariable( "VariableTest" ) );
    } finally {
      if ( originalValue == null ) {
        System.clearProperty( propertyName );
      } else {
        System.setProperty( propertyName, originalValue );
      }
    }
  }

  @Test
  public void testPopulateInputs_scheduleDoesNotOverrideInternalVariables() {
    PdiAction action = actionWithLegacyPreference( true );
    String variableName = "Internal.Job.Filename.Directory";
    action.setVariables( singletonVariable( variableName, "" ) );
    action.setVarArgs( singletonVarArg( variableName, "/scheduled/dir" ) );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( variableName, "/kettle/dir" );

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( "/kettle/dir", varSpace.getVariable( variableName ) );
  }

  @Test
  public void testPopulateInputs_trackingMetadataSkippedWhenVariablesNull() {
    PdiAction action = actionWithLegacyPreference( true );
    action.setVarArgs( singletonVarArg( PdiAction.SCHEDULER_VARIABLE_OVERRIDES_TRACKED, "true" ) );
    VariableSpace varSpace = new Variables();

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertNull( varSpace.getVariable( PdiAction.SCHEDULER_VARIABLE_OVERRIDES_TRACKED ) );
  }

  private void assertLegacySystemPropertyValue( String propertyName, String propertyValue, String expected ) {
    System.setProperty( propertyName, propertyValue );
    PdiAction action = spy( new PdiAction() );
    doReturn( new Properties() ).when( action ).getPluginSettings();
    action.setVariables( singletonVariable( "VariableTest", "" ) );
    action.setVarArgs( singletonVarArg( "VariableTest", "/data/stored" ) );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "VariableTest", "/data/current" );

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( expected, varSpace.getVariable( "VariableTest" ) );
  }

  private PdiAction actionWithLegacyPreference( boolean value ) {
    PdiAction action = spy( new PdiAction() );
    Properties properties = new Properties();
    properties.setProperty( PdiAction.PREFER_KETTLE_PROPERTIES_FOR_LEGACY_SCHEDULES_PROPERTY,
      Boolean.toString( value ) );
    doReturn( properties ).when( action ).getPluginSettings();
    return action;
  }

  private Map<String, String> singletonVariable( String name, String value ) {
    Map<String, String> variables = new HashMap<>();
    variables.put( name, value );
    return variables;
  }

  private Map<String, Object> singletonVarArg( String name, Object value ) {
    Map<String, Object> varArgs = new HashMap<>();
    varArgs.put( name, value );
    return varArgs;
  }
}
