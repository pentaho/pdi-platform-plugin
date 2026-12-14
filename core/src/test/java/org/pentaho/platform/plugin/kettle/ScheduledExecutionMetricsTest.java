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
import org.junit.Test;
import org.pentaho.di.trans.Trans;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Token-level scale tests complement PdiActionTest's real engine/listener lifecycle tests. */
public class ScheduledExecutionMetricsTest {
  private ScheduledExecutionMetrics scope() {
    Trans root = mock( Trans.class );
    when( root.getLogChannelId() ).thenReturn( "root" );
    return new ScheduledExecutionMetrics( root, mock( Log.class ) );
  }

  @Test
  public void reusedJobEntryChannelSurvivesMoreThanTenThousandSequentialEngines() throws Exception {
    ScheduledExecutionMetrics scope = scope();
    CountDownLatch lastEntered = new CountDownLatch( 1 );
    CountDownLatch finishLast = new CountDownLatch( 1 );
    CountDownLatch cleaned = new CountDownLatch( 1 );
    AtomicInteger barriers = new AtomicInteger();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    AtomicReference<Object> last = new AtomicReference<>();
    AtomicReference<Set<String>> released = new AtomicReference<>();
    Runnable next = new Runnable() {
      @Override public void run() {
        try {
          if ( barriers.incrementAndGet() < 10050 ) {
            // Pipeline the next engine through the SAME worker, without one thread/sleep per engine.
            Object token = reserve( scope, "job-entry", this, null );
            if ( token == null ) {
              throw new IllegalStateException( "Reusing a drained ID must not exhaust the ownership limit" );
            }
            last.set( token );
            finished( scope, token );
          } else {
            lastEntered.countDown();
            if ( !finishLast.await( 30, TimeUnit.SECONDS ) ) {
              throw new IllegalStateException( "Last engine was not released" );
            }
          }
        } catch ( Throwable e ) {
          failure.set( e );
          lastEntered.countDown();
        }
      }
    };
    try {
      Object first = reserve( scope, "job-entry", next, null );
      finished( scope, first );
      assertTrue( lastEntered.await( 30, TimeUnit.SECONDS ) );
      assertNull( failure.get() );
      synchronized ( scope ) {
        assertEquals( false, field( scope, "abandoned" ) );
        assertEquals( 1, pending( scope ).size() );
        assertEquals( java.util.Collections.singleton( "job-entry" ), field( scope, "completed" ) );
        assertNull( field( scope, "release" ) );
      }
      scope.release( ids -> {
        released.set( new HashSet<>( ids ) );
        cleaned.countDown();
      } );
      finishLast.countDown();
      assertTrue( cleaned.await( 10, TimeUnit.SECONDS ) );
      assertNull( "Worker failure must reach the test thread", failure.get() );
      assertEquals( new HashSet<>( java.util.Arrays.asList( "root", "job-entry" ) ), released.get() );
      assertEquals( 10050, barriers.get() );
      assertNull( field( last.get(), "barrier" ) );
      // Real engines can invoke a retained listener token twice, including after its closure was cleared.
      finished( scope, first );
      finished( scope, last.get() );
      assertCleared( scope );
    } finally {
      finishLast.countDown();
      scope.abandon();
    }
  }

  @Test
  public void asyncBatchAndIndexedMultiLevelChainsDoLinearWork() throws Exception {
    ScheduledExecutionMetrics scope = scope();
    CountingSet tokens = new CountingSet();
    setField( scope, "pending", tokens );
    AtomicInteger barriers = new AtomicInteger();
    AtomicReference<Set<String>> released = new AtomicReference<>();
    CountDownLatch cleaned = new CountDownLatch( 1 );
    try {
      synchronized ( scope ) {
        for ( int i = 0; i < 3000; i++ ) {
          String parent = "async-" + i;
          Object token = reserve( scope, parent, barriers::incrementAndGet, null );
          reserve( scope, "sync-" + i, barriers::incrementAndGet, parent );
          reserve( scope, "leaf-" + i, barriers::incrementAndGet, "sync-" + i );
          finished( scope, token );
          finished( scope, token ); // Deduplication must cover queued and in-flight tokens.
        }
        scope.release( ids -> {
          released.set( new HashSet<>( ids ) );
          cleaned.countDown();
        } );
      }
      assertTrue( cleaned.await( 30, TimeUnit.SECONDS ) );
      assertEquals( 9001, released.get().size() );
      assertEquals( 9000, barriers.get() );
      assertEquals( "No per-completion/schedule traversal of all pending tokens", 0, tokens.visits );
      assertCleared( scope );
    } finally {
      scope.abandon();
    }
  }

  @Test
  public void reusedAndConcurrentParentChannelsCannotUseStaleCertificates() throws Exception {
    ScheduledExecutionMetrics scope = scope();
    // Keep draining deterministic here; real daemon and listener barriers are exercised above and in PdiActionTest.
    setField( scope, "workerRunning", true );
    AtomicInteger children = new AtomicInteger();
    try {
      Object old = reserve( scope, "shared", () -> { }, null );
      finished( scope, old );
      drain( scope );
      setField( scope, "workerRunning", true );
      Object first = reserve( scope, "shared", () -> { }, null );
      Object second = reserve( scope, "shared", () -> { }, null );
      Object child = reserve( scope, "child", children::incrementAndGet, "shared" );
      reserve( scope, "grandchild", children::incrementAndGet, "child" );
      assertEquals( false, field( child, "called" ) );
      finished( scope, first );
      drain( scope );
      assertEquals( 0, children.get() );
      assertEquals( 3, pending( scope ).size() );
      setField( scope, "workerRunning", true );
      finished( scope, second );
      drain( scope );
      assertEquals( 2, children.get() );
      assertTrue( pending( scope ).isEmpty() );
      assertNull( field( child, "barrier" ) );
      // Duplicate callback AFTER drain must not enqueue a null barrier or abandon the owner.
      finished( scope, first );
      assertEquals( false, field( scope, "abandoned" ) );
      assertTrue( ( (java.util.Deque<?>) field( scope, "ready" ) ).isEmpty() );

      // Late registration under an already quiescent channel propagates through another level.
      setField( scope, "workerRunning", true );
      reserve( scope, "late", children::incrementAndGet, "shared" );
      reserve( scope, "late-leaf", children::incrementAndGet, "late" );
      drain( scope );
      assertEquals( 4, children.get() );
      assertTrue( pending( scope ).isEmpty() );
    } finally {
      scope.abandon();
    }
    assertCleared( scope );
  }

  @Test
  public void pendingDuplicateIdsStillConsumeOneTokenEachAndOverflowFailsClosed() throws Exception {
    ScheduledExecutionMetrics scope = scope();
    setField( scope, "workerRunning", true );
    List<Object> tokens = new ArrayList<>();
    for ( int i = 0; i < 10000; i++ ) {
      Object token = reserve( scope, "same", () -> { }, "uncompleted-parent" );
      assertNotNull( token );
      tokens.add( token );
      finished( scope, token );
    }
    assertNull( reserve( scope, "same", () -> { }, null ) );
    assertEquals( true, field( scope, "abandoned" ) );
    scope.release( ids -> fail( "Overflow must retain metrics" ) );
    for ( Object token : tokens ) {
      assertNull( field( token, "barrier" ) );
    }
    assertCleared( scope );
  }

  @Test
  public void distinctCompletedIdsRemainBoundedAndRootCertificateCounts() throws Exception {
    ScheduledExecutionMetrics scope = scope();
    try {
      setField( scope, "workerRunning", true );
      for ( int i = 0; i < 10000; i++ ) {
        Object token = reserve( scope, "distinct-" + i, () -> { }, null );
        assertNotNull( token );
        finished( scope, token );
      }
      drain( scope );
      assertTrue( pending( scope ).isEmpty() );
      assertEquals( 10000, ( (Set<?>) field( scope, "completed" ) ).size() );
      // Adding the distinct root certificate would exceed the retained-state budget.
      scope.release( ids -> fail( "The root must not bypass the ownership bound" ) );
      assertEquals( true, field( scope, "abandoned" ) );
      assertCleared( scope );
    } finally {
      scope.abandon();
    }
  }

  @Test
  public void mixedCompletedAndPendingStateUsesOneCombinedBudget() throws Exception {
    ScheduledExecutionMetrics scope = scope();
    try {
      setField( scope, "workerRunning", true );
      for ( int i = 0; i < 9999; i++ ) {
        Object token = reserve( scope, "distinct-" + i, () -> { }, null );
        finished( scope, token );
      }
      drain( scope );
      Object active = reserve( scope, "distinct-0", () -> { }, null );
      assertNotNull( "An active duplicate still consumes a pending token", active );
      assertEquals( 1, pending( scope ).size() );
      assertEquals( 9999, ( (Set<?>) field( scope, "completed" ) ).size() );
      assertNull( reserve( scope, "distinct-0", () -> { }, null ) );
      assertNull( field( active, "barrier" ) );
      assertCleared( scope );
    } finally {
      scope.abandon();
    }
  }

  @Test
  public void rootCertificateAlreadyRecordedDoesNotConsumeAnotherSlot() throws Exception {
    ScheduledExecutionMetrics scope = scope();
    setField( scope, "workerRunning", true );
    for ( int i = 0; i < 10000; i++ ) {
      Object token = reserve( scope, i == 0 ? "root" : "distinct-" + i, () -> { }, null );
      finished( scope, token );
    }
    drain( scope );
    AtomicInteger cleaned = new AtomicInteger();
    scope.release( ids -> {
      assertEquals( 10000, ids.size() );
      cleaned.incrementAndGet();
    } );
    assertEquals( 1, cleaned.get() );
    assertCleared( scope );
  }

  @Test
  public void abandonWhileBarrierInFlightClearsEverythingWithoutNullBarrierOrRestart() throws Exception {
    ScheduledExecutionMetrics scope = scope();
    CountDownLatch entered = new CountDownLatch( 1 );
    CountDownLatch finish = new CountDownLatch( 1 );
    CountDownLatch exited = new CountDownLatch( 1 );
    AtomicReference<Throwable> failure = new AtomicReference<>();
    AtomicReference<Thread> worker = new AtomicReference<>();
    AtomicInteger children = new AtomicInteger();
    try {
      Object token = reserve( scope, "active", () -> {
        worker.set( Thread.currentThread() );
        entered.countDown();
        try {
          if ( !finish.await( 30, TimeUnit.SECONDS ) ) {
            throw new IllegalStateException( "In-flight barrier was not released" );
          }
        } catch ( Throwable e ) {
          failure.set( e );
        } finally {
          exited.countDown();
        }
      }, null );
      reserve( scope, "child", children::incrementAndGet, "active" );
      finished( scope, token );
      assertTrue( entered.await( 10, TimeUnit.SECONDS ) );
      scope.abandon();
      finished( scope, token );
      assertNull( field( token, "barrier" ) );
      assertCleared( scope );
      finish.countDown();
      assertTrue( exited.await( 10, TimeUnit.SECONDS ) );
      worker.get().join( 10000 );
      assertFalse( "Abandoned worker must exit without restarting", worker.get().isAlive() );
      assertNull( "Barrier failure must reach the test thread", failure.get() );
      assertEquals( "Abandoned child must not run", 0, children.get() );
    } finally {
      finish.countDown();
      scope.abandon();
    }
  }

  private static Object reserve( ScheduledExecutionMetrics scope, String id, Runnable barrier, String parent )
    throws Exception {
    Method method = ScheduledExecutionMetrics.class.getDeclaredMethod( "reserve", String.class, Runnable.class,
      String.class );
    method.setAccessible( true );
    return method.invoke( scope, id, barrier, parent );
  }

  private static void finished( ScheduledExecutionMetrics scope, Object token ) throws Exception {
    Method method = ScheduledExecutionMetrics.class.getDeclaredMethod( "finished", token.getClass() );
    method.setAccessible( true );
    method.invoke( scope, token );
  }

  private static void drain( ScheduledExecutionMetrics scope ) throws Exception {
    Method method = ScheduledExecutionMetrics.class.getDeclaredMethod( "drain" );
    method.setAccessible( true );
    method.invoke( scope );
  }

  private static Object field( Object owner, String name ) throws Exception {
    Field field = owner.getClass().getDeclaredField( name );
    field.setAccessible( true );
    return field.get( owner );
  }

  private static void setField( Object owner, String name, Object value ) throws Exception {
    Field field = owner.getClass().getDeclaredField( name );
    field.setAccessible( true );
    field.set( owner, value );
  }

  private static Set<?> pending( ScheduledExecutionMetrics scope ) throws Exception {
    return (Set<?>) field( scope, "pending" );
  }

  private static void assertCleared( ScheduledExecutionMetrics scope ) throws Exception {
    synchronized ( scope ) {
      assertTrue( pending( scope ).isEmpty() );
      assertTrue( ( (Set<?>) field( scope, "completed" ) ).isEmpty() );
      assertTrue( ( (Map<?, ?>) field( scope, "pendingByChannel" ) ).isEmpty() );
      assertTrue( ( (Map<?, ?>) field( scope, "synchronousChildren" ) ).isEmpty() );
      assertTrue( ( (java.util.Deque<?>) field( scope, "ready" ) ).isEmpty() );
      assertNull( field( scope, "release" ) );
    }
  }

  /** Count actual traversal operations, not wall-clock time; contains/remove remain hash lookups. */
  private static class CountingSet extends AbstractSet<Object> {
    private final Set<Object> delegate = new HashSet<>();
    private int visits;

    @Override public Iterator<Object> iterator() {
      Iterator<Object> iterator = delegate.iterator();
      return new Iterator<Object>() {
        @Override public boolean hasNext() {
          return iterator.hasNext();
        }

        @Override public Object next() {
          visits++;
          return iterator.next();
        }
      };
    }

    @Override public int size() {
      return delegate.size();
    }

    @Override public boolean add( Object token ) {
      return delegate.add( token );
    }

    @Override public boolean contains( Object token ) {
      return delegate.contains( token );
    }

    @Override public boolean remove( Object token ) {
      return delegate.remove( token );
    }

    @Override public void clear() {
      delegate.clear();
    }
  }
}