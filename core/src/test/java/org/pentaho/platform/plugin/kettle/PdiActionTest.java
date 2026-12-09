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
import org.pentaho.commons.connection.IPentahoResultSet;
import org.pentaho.commons.connection.memory.MemoryMetaData;
import org.pentaho.commons.connection.memory.MemoryResultSet;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.Result;
import org.pentaho.di.core.logging.LogLevel;
import org.pentaho.di.core.variables.VariableSpace;
import org.pentaho.di.core.variables.Variables;
import org.pentaho.di.job.Job;
import org.pentaho.di.core.parameters.NamedParams;
import org.pentaho.di.core.bowl.Bowl;
import org.pentaho.di.job.JobExecutionConfiguration;
import org.pentaho.di.job.JobMeta;
import org.pentaho.di.repository.Repository;
import org.pentaho.di.repository.filerep.KettleFileRepositoryMeta;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransExecutionConfiguration;
import org.pentaho.di.trans.TransMeta;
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

import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class PdiActionTest {

  private static final String TEST_LOG_LEVEL_PARAM = "Rowlevel";
  private static final String TEST_TRUE_BOOLEAN_PARAM = "true";
  private static final String TEST_FALSE_BOOLEAN_PARAM = "false";
  private static final String TEST_START_COPY_NAME_PARAM = "startCopyName";

  private QuartzScheduler scheduler;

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
  public void testPopulateInputs_legacyPreferenceProtectsProjectDir() {
    PdiAction action = actionWithLegacyPreference( true );
    action.setVariables( singletonVariable( "projectDir", "" ) );
    action.setVarArgs( singletonVarArg( "projectDir", "/project/scheduled" ) );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( "projectDir", "/project/default" );

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( "/project/scheduled", varSpace.getVariable( "projectDir" ) );
  }

  @Test
  public void testPopulateVariables_appliesProjectDirBeforeMetadataLoad() {
    PdiAction action = actionWithLegacyPreference( false );
    action.setVariables( singletonVariable( "projectDir", "/projects/demo" ) );
    VariableSpace varSpace = new Variables();

    action.populateVariables( varSpace );

    assertEquals( "/projects/demo", varSpace.getVariable( "projectDir" ) );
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
  public void testPopulateInputs_legacyPreferenceProtectsInternalVariables() {
    PdiAction action = actionWithLegacyPreference( true );
    String variableName = "Internal.Job.Filename.Directory";
    action.setVariables( singletonVariable( variableName, "" ) );
    action.setVarArgs( singletonVarArg( variableName, "/scheduled/dir" ) );
    VariableSpace varSpace = new Variables();
    varSpace.setVariable( variableName, "/kettle/dir" );

    action.populateInputs( mock( NamedParams.class ), varSpace );

    assertEquals( "/scheduled/dir", varSpace.getVariable( variableName ) );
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
