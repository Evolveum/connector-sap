/*
 * Copyright (c) 2010-2016 Evolveum
 * Copyright (c) 2026 IS4IT
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.evolveum.polygon.connector.sap;

import com.sap.conn.jco.*;
import org.identityconnectors.common.StringUtil;
import org.identityconnectors.common.logging.Log;
import org.identityconnectors.common.security.GuardedString;
import org.identityconnectors.framework.common.FrameworkUtil;
import org.identityconnectors.framework.common.exceptions.*;
import org.identityconnectors.framework.common.objects.*;
import org.identityconnectors.framework.common.objects.filter.FilterTranslator;
import org.identityconnectors.framework.spi.Configuration;
import org.identityconnectors.framework.spi.ConnectorClass;
import org.identityconnectors.framework.spi.PoolableConnector;
import org.identityconnectors.framework.spi.operations.*;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerException;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.StringWriter;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.*;

@ConnectorClass(displayNameKey = "sap.connector.display", configurationClass = SapConfiguration.class)
public class SapConnector implements PoolableConnector, TestOp, SchemaOp, SearchOp<SapFilter>, CreateOp, DeleteOp, UpdateOp,
        SyncOp, ScriptOnConnectorOp {

    private static final Log LOG = Log.getLog(SapConnector.class);

    private static final String SEPARATOR = "."; // between structure and his attributes, for example ADDRESS.FIRSTNAME
    // used BAPI functions in connector
    private static final String[] BAPI_FUNCTION_LIST = {"BAPI_USER_GETLIST", "BAPI_USER_GET_DETAIL", "BAPI_USER_CREATE1",
            "BAPI_TRANSACTION_COMMIT", "BAPI_TRANSACTION_ROLLBACK", "BAPI_USER_DELETE",
            "BAPI_USER_CHANGE", "BAPI_USER_LOCK", "BAPI_USER_UNLOCK", "BAPI_USER_ACTGROUPS_ASSIGN",
            "SUSR_USER_CHANGE_PASSWORD_RFC", "SUSR_GENERATE_PASSWORD",
            "BAPI_USER_PROFILES_ASSIGN", "BAPI_HELPVALUES_GET",
            "SUSR_LOGIN_CHECK_RFC", "PASSWORD_FORMAL_CHECK",
            "SUSR_GET_ADMIN_USER_LOGIN_INFO", "GET_SYSTEM_TIME_REMOTE"
//            , "SUSR_BAPI_USER_UNLOCK"

            /*"BAPI_ADDRESSORG_GETDETAIL", "BAPI_ORGUNITEXT_DATA_GET", */ /* BAPI to Read Organization Addresses, Get data on organizational unit  */

            /*"BAPI_OUTEMPLOYEE_GETLIST", "BAPI_EMPLOYEE_GETDATA", */ /* List of employees in a payroll area, Find Personnel Numbers for Specified Search Criteria  - not found in SAP :((( */

            /*"BAPI_USER_LOCPROFILES_ASSIGN", "BAPI_USER_LOCPROFILES_READ", "BAPI_USER_LOCPROFILES_DELETE" */ /* CUA landscape*/
            /*"BAPI_USER_LOCACTGROUPS_READ", "BAPI_USER_LOCACTGROUPS_DELETE", "BAPI_USER_LOCACTGROUPS_ASSIGN" */ /* CUA landscape*/

            /*"BAPI_USER_EXISTENCE_CHECK", */ /* handled over Exception and parameter RETURN */
            /*"BAPI_USER_ACTGROUPS_DELETE", */ /* replaced with BAPI_USER_ACTGROUPS_ASSIGN */
            /*"BAPI_USER_PROFILES_DELETE" */ /* replaced with BAPI_USER_PROFILES_ASSIGN, NON CUA landscape */
            /*"BAPI_USER_DISPLAY",*/ /*Don't need, using BAPI_USER_GET_DETAIL */
            /*"SUSR_BAPI_USER_LOCK", "BAPI_USER_CREATE" */ /*DO NOT USE !*/
    };

    // SAP roles, groups, profiles
    private static final String AGR_NAME = "AGR_NAME";
    public static final String ACTIVITYGROUPS = "ACTIVITYGROUPS";
    public static final String ACTIVITYGROUPS__ARG_NAME = ACTIVITYGROUPS + SEPARATOR + AGR_NAME;

    private static final String BAPIPROF = "BAPIPROF";
    public static final String PROFILES = "PROFILES";
    public static final String PROFILES_BAPIPROF = PROFILES + SEPARATOR + BAPIPROF;
    public static final String PROFILE_NAME = "PROFILE"; // also as objectClass name

    private static final String USERGROUP = "USERGROUP";
    public static final String GROUPS = "GROUPS";
    public static final String GROUPS_USERGROUP = GROUPS + SEPARATOR + USERGROUP;

    private static final Map<String, String> TABLE_OBJECT_CLASS_DESCRIPTIONS = Map.of(
            "ACTIVITYGROUP", "SAP role definition",
            "GROUP", "SAP user group in user master maintenance");

    // see for example http://www.sapdatasheet.org/abap/func/BAPI_USER_GET_DETAIL.html
    // these "Paremeter name"-s we can read and write in Type "Exporting"
    private static final String[] READ_WRITE_PARAMETERS = {"ADDRESS", "DEFAULTS", "UCLASS", "LOGONDATA", "ALIAS", "COMPANY", "REF_USER"};
    // these "Paremeter name"-s we can only read (don't have appropirade parameters in BAPI_USER_CHANGE)
    static final String[] READ_ONLY_PARAMETERS = {"ISLOCKED", "LASTMODIFIED", "SNC", "ADMINDATA", "IDENTITY"};
    // variable version of READ_ONLY_PARAMETERS that could be set through connector configuration
    private String[] readOnlyParams;
    // these attributes in "ADDRESS" parameter name we can't update, only set, because "ADDRESSX" in BAPI_USER_CHANGE don't contains these fields
    private static final String[] CREATE_ONLY_ATTRIBUTES = {"ADDRESS" + SEPARATOR + "COUNTY_CODE", "ADDRESS" + SEPARATOR + "COUNTY",
            "ADDRESS" + SEPARATOR + "TOWNSHIP_CODE", "ADDRESS" + SEPARATOR + "TOWNSHIP", "DEFAULTS" + SEPARATOR + "CATTKENNZ"};


    // supported tables reading & writing in tables parameter type
    // "UCLASSSYS", "EXTIDHEAD", "EXTIDPART", "SYSTEMS" not supported yet
    public static final String[] TABLETYPE_PARAMETER_LIST = {"PARAMETER", PROFILES, ACTIVITYGROUPS,
            "RETURN", "ADDTEL", "ADDFAX", "ADDTTX", "ADDTLX", "ADDSMTP", "ADDRML", "ADDX400", "ADDRFC", "ADDPRT", "ADDSSF",
            "ADDURI", "ADDPAG", "ADDCOMREM", "PARAMETER1", GROUPS/*, "UCLASSSYS", "EXTIDHEAD", "EXTIDPART", "SYSTEMS"*/};

    // these tables on update use "change flag" explicitly as is
    private static final List<String> TABLES_WITH_CHANGE_FLAG = Arrays.asList(GROUPS, "PARAMETER", "PARAMETER1");
    // these communication data tables on update use "change flag" in "ADDCOMX"
    private static final List<String> COMMUNICATION_DATA_TABLES_WITH_CHANGE_FLAG = Arrays.asList("ADDTEL",
            "ADDFAX", "ADDTTX", "ADDTLX", "ADDSMTP", "ADDRML", "ADDX400", "ADDRFC", "ADDPRT", "ADDSSF", "ADDURI", "ADDPAG", "ADDCOMREM");

    // with these tables we can manipulate as XML line with all his attributes (for example ACTIVITYGROUPS)
    // and also as only string keys (for example ACTIVITYGROUPS.AGR_NAME) - used in midPoint associations
    public static final Map<String, String> TABLETYPE_PARAMETER_KEYS = new HashMap<>();

    static {
        TABLETYPE_PARAMETER_KEYS.put(ACTIVITYGROUPS, AGR_NAME);
        TABLETYPE_PARAMETER_KEYS.put(PROFILES, BAPIPROF);
        TABLETYPE_PARAMETER_KEYS.put(GROUPS, USERGROUP);
    }

    // LOGONDATA
    private static final String GLTGV = "GLTGV";        //User valid from, AttributeInfo ENABLE_DATE, "LOGONDATA.GLTGV"
    private static final String GLTGB = "GLTGB";        //User valid to, AttributeInfo DISABLE_DATE; "LOGONDATA.GLTGB"

    //ISLOCKED
    private static final String LOCAL_LOCK = "LOCAL_LOCK";     // Local_Lock - Logon generally locked for the local system
    private static final String GLOBAL_LOCK = "GLOB_LOCK";     // GLOB_LOCK - Higher level lock probably
    private static final String WRNG_LOGON = "WRNG_LOGON";     // WRNG_LOGON - Password logon locked by incorrect logon attempts

    public static final String USERNAME = "USERNAME";

    // PASSWORD
    private static final String BAPIPWD = "BAPIPWD";

    //USER_LOGIN_INFO prefix
    private static final String USER_LOGIN_INFO = "USER_LOGIN_INFO";

    public static final SimpleDateFormat SAP_DF = new SimpleDateFormat("yyyy-MM-dd");
    public static final SimpleDateFormat DATE_TIME = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
    // internal SAP DATS/TIMS formats, used as LOW values for BAPI_USER_GETLIST SELECTION_RANGE (MODDATE/MODTIME)
    private static final SimpleDateFormat SAP_DATS = new SimpleDateFormat("yyyyMMdd");
    private static final SimpleDateFormat SAP_TIMS = new SimpleDateFormat("HHmmss");

    private static final String SELECT = "X";

    private SapConfiguration configuration;
    private JCoDestination destination;
    private Map<String, Integer> sapAttributesLength = new HashMap<String, Integer>();
    private Map<String, String> sapAttributesType = new HashMap<String, String>();

	private SapFilter baseAccountQuery;

    private Transformer xmlTransformer;

    // RFC_READ_TABLE metadata caches, populated lazily and kept for the connector instance's lifetime.
    // A table's DDIC field layout and key columns do not change while the connector is in use, and the
    // connector pool is flushed when the configuration/schema changes, so this avoids repeating the
    // NO_DATA structure read and the DD03L key lookup on every search. Cleared in dispose().
    private final Map<String, ReadTableStructure> tableStructureCache = new HashMap<>();
    private final Map<String, List<String>> tableKeyCache = new HashMap<>();

    @Override
    public Configuration getConfiguration() {
        return configuration;
    }

    @Override
    public void init(Configuration configuration) {
        this.configuration = (SapConfiguration) configuration;
        LOG.info("Initialization start, configuration: {0}", this.configuration.toString());

        CustomDestinationDataProvider myProvider = CustomDestinationDataProvider.getInstance();

        //register the provider with the JCo environment;
        //catch IllegalStateException if an instance is already registered
        try {
            if (!com.sap.conn.jco.ext.Environment.isDestinationDataProviderRegistered()) {
                com.sap.conn.jco.ext.Environment.registerDestinationDataProvider(myProvider);
            }
        } catch (IllegalStateException providerAlreadyRegisteredException) {
            //somebody else registered its implementation,
            //stop the execution
            throw new ConnectorIOException(providerAlreadyRegisteredException.getMessage(), providerAlreadyRegisteredException);
        }

        //properties for destination from config
        Properties props = this.configuration.getDestinationProperties();

        String destinationName = this.configuration.getFinalDestinationName();

        Properties destProps = myProvider.getDestinationProperties(destinationName);
        if (destProps == null || !destProps.equals(props)){
            myProvider.setDestinationProperties(destinationName, props);
        }
        // set read only parameters from gui connector configuration
        readOnlyParams =  this.configuration.getReadOnlyParams();
        
        baseAccountQuery = this.configuration.parseBaseAccountQuery();

        if (this.configuration.SNC_MODE_ON.equals(this.configuration.getSncMode())) {
            createDestinationDataFile(destinationName, props);
        }

        // create destination & ping it
        try {
            this.destination = JCoDestinationManager.getDestination(destinationName);
            this.destination.ping();
        } catch (JCoException e) {
            throw new ConnectorIOException(e.getMessage(), e);
        }

        // validate & initialize tables
        configuration.validate();
        // read schema
        schema();

        LOG.info("Initialization finished");
    }


    @Override
    public void checkAlive() {
        if (this.destination == null || !this.destination.isValid()) {
            LOG.ok("check alive: FAILED");
            throw new ConnectorException("Connection check failed");
        }
        try {
            this.destination.ping();
        } catch (JCoException e) {
            LOG.ok("connection ping FAILED: "+e);
            throw new ConnectorException("Connection ping failed", e);
        }
        LOG.ok("check alive: OK");
    }


    private void createDestinationDataFile(String destinationName, Properties connectProperties)
    {
        String fileName = destinationName+".jcoDestination";
        try
        {
            File destCfg = new File(fileName);
            destCfg.deleteOnExit(); // only temporary files
            FileOutputStream fos = new FileOutputStream(destCfg,false);
            connectProperties.store(fos, "for tests only !");
            fos.close();
            LOG.ok("destination file was created: "+destCfg.getName()+", "+destCfg.getAbsolutePath());
        }
        catch (Exception e)
        {
            throw new RuntimeException("Unable to create the destination file: "+fileName, e);
        }
    }

    private void deleteDestinationDataFile(String destinationName)
    {
        String fileName = destinationName+".jcoDestination";
        try
        {
            File destCfg = new File(fileName);
            boolean deleted = destCfg.delete();
            if (deleted) {
                LOG.ok("destination file was deleted: " + destCfg.getName() + ", " + destCfg.getAbsolutePath());
            }
        }
        catch (Exception e)
        {
            LOG.warn("Unable to delete the destination file: "+fileName, e);
        }
    }

    @Override
    public void dispose() {
        if ((this.destination != null) && (JCoContext.isStateful(this.destination))) {
            if (this.configuration != null && this.configuration.SNC_MODE_ON.equals(this.configuration.getSncMode())) {
                deleteDestinationDataFile(this.destination.getDestinationName());
            }
            try {
                JCoContext.end(this.destination);
            } catch (JCoException jcoe) {
                throw new ConnectorIOException(jcoe.getMessage(), jcoe);
            }
        }
        tableStructureCache.clear();
        tableKeyCache.clear();
        this.configuration = null;
    }

    @Override
    public void test() {
        try {
            this.destination.ping();
            if (configuration.getTestBapiFunctionPermission()) {

                // (1) Hardcoded list of BAPIs the connector always (potentially) needs. Conditional
                // skips: _TRANSACTION_ when useTransaction=false, and SUSR_GET_ADMIN_USER_LOGIN_INFO
                // when alsoReadLoginInfo=false. Everything else stays in the probe because midPoint
                // can reach any of these code paths during create/update/delete/password.
                List<String> notFoundFunctions = new LinkedList<>();
                for (String function : BAPI_FUNCTION_LIST) {
                    if (skipFunctionForCurrentConfig(function)) {
                        continue;
                    }
                    JCoFunction jcoFunc = this.destination.getRepository().getFunction(function);
                    if (jcoFunc == null) {
                        notFoundFunctions.add(function);
                    }
                }

                // (2) The actually-configured table-read FM. Replaces the previously hardcoded
                // RFC_GET_TABLE_ENTRIES check so a resource that opted into RFC_READ_TABLE /
                // BBP_RFC_READ_TABLE / a custom Z-FM gets its real FM probed, not the legacy one.
                String tableReadFn = configuration.getTableReadFunction();
                if (this.destination.getRepository().getFunction(tableReadFn) == null) {
                    notFoundFunctions.add(tableReadFn + " (configured tableReadFunction)");
                }

                if (!notFoundFunctions.isEmpty()) {
                    throw new ConfigurationException("these BAPI functions are not accessible: " + notFoundFunctions);
                }

                // (3) Probe read access to every SAP table the resource will actually touch:
                // every <cfg:tables> alias, every <cfg:subTables> entry, and - in RFC_READ_TABLE
                // mode - DD03L (the data dictionary used for column metadata / key discovery).
                // In RFC_READ_TABLE mode the per-table WHERE clause is applied so syntax / unknown
                // column / S_TABU_DIS errors all surface at test time; a WHERE that legitimately
                // matches zero rows does NOT fail the probe (SAP returns normally with empty
                // data). Permission failures aggregate into one ConfigurationException listing
                // each unreachable table, so a misconfigured resource produces one clear report
                // rather than failing one search at a time at runtime.
                List<String> notReadableTables = new LinkedList<>();
                if (configuration.isReadTableMode()) {
                    probeTableReadAccessInto(notReadableTables, "DD03L",
                            "DDIC dictionary, used for schema discovery and key detection", null);
                }
                Map<String, String> tableWhereByAlias = configuration.getTableWhere();
                for (Map.Entry<String, String> entry : configuration.getTableNames().entrySet()) {
                    String alias = entry.getKey();
                    probeTableReadAccessInto(notReadableTables, entry.getValue(),
                            "table alias '" + alias + "'",
                            tableWhereByAlias.get(alias));
                }
                for (Map.Entry<String, List<SubTableMetadata>> aliasEntry
                        : configuration.getSubTablesMetadata().entrySet()) {
                    for (SubTableMetadata sub : aliasEntry.getValue()) {
                        // A sub-table WHERE that references root-row fields (<rootAlias>.<field>)
                        // can only be resolved per-row at runtime; we have no root row here, so
                        // probe without the WHERE in that case - existence + read auth still get
                        // checked, only the WHERE syntax/columns don't.
                        String subWhere = sub.getRootFieldReferences().isEmpty() ? sub.getWhere() : null;
                        probeTableReadAccessInto(notReadableTables, sub.getTableName(),
                                "sub-table of alias '" + aliasEntry.getKey() + "'",
                                subWhere);
                    }
                }
                if (!notReadableTables.isEmpty()) {
                    throw new ConfigurationException(
                            "these SAP tables are not readable by the connector user: "
                                    + notReadableTables);
                }

                // (4) Existing transaction-context smoke test.
                if (configuration.getUseTransaction()) {
                    JCoContext.begin(destination);
                    JCoContext.end(destination);
                }
            }
        } catch (JCoException e) {
            throw new ConfigurationException(e.getMessage(), e);
        }
    }

    /**
     * Returns {@code true} when {@code function} can be skipped in the {@link #test()} probe
     * because the surrounding feature is turned off in the configuration. Keeps test() readable
     * and makes new conditional skips easy to add.
     */
    private boolean skipFunctionForCurrentConfig(String function) {
        if (!configuration.getUseTransaction() && function.contains("_TRANSACTION_")) {
            return true;
        }
        if (!configuration.getAlsoReadLoginInfo() && "SUSR_GET_ADMIN_USER_LOGIN_INFO".equals(function)) {
            return true;
        }
        return false;
    }

    /**
     * Probes read access to {@code tableName} using the active table-read path. In
     * {@code RFC_READ_TABLE} mode does a server-side capped one-row read ({@code ROWCOUNT=1},
     * {@code USE_ET_DATA_4_RETURN=X} when supported) with the optional per-table {@code whereClause}
     * applied as {@code OPTIONS}; this catches WHERE-syntax errors ({@code OPTION_NOT_VALID}),
     * unknown columns in the WHERE ({@code FIELD_NOT_VALID}), and table-level
     * S_TABU_DIS / NOT_AUTHORIZED failures, while a WHERE that legitimately matches zero rows
     * still succeeds (SAP returns normally with no data, no exception). In the legacy
     * {@code RFC_GET_TABLE_ENTRIES} path WHERE/OPTIONS is not supported by the FM, so the probe
     * is a {@code MAX_ENTRIES=1} call and {@code whereClause} is ignored. Adds a human-readable
     * entry to {@code failures} on error; the test() driver aggregates them.
     */
    private void probeTableReadAccessInto(List<String> failures, String tableName, String role,
            String whereClause) {
        try {
            if (configuration.isReadTableMode()) {
                JCoFunction function = getReadTableFunction();
                JCoParameterList imports = function.getImportParameterList();
                imports.setValue("QUERY_TABLE", tableName);
                imports.setValue("ROWCOUNT", 1);
                if (imports.getListMetaData().hasField("USE_ET_DATA_4_RETURN")) {
                    // Avoid DATA_BUFFER_EXCEEDED on wide tables - their row image would otherwise
                    // overflow the legacy DATA work area at 512 bytes.
                    imports.setValue("USE_ET_DATA_4_RETURN", "X");
                }
                setOptions(function, whereClause);
                function.execute(destination);
            } else {
                JCoFunction function = destination.getRepository().getFunction(SapConfiguration.FN_GET_TABLE_ENTRIES);
                if (function == null) {
                    throw new RuntimeException(SapConfiguration.FN_GET_TABLE_ENTRIES + " not found");
                }
                function.getImportParameterList().setValue("TABLE_NAME", tableName);
                function.getImportParameterList().setValue("MAX_ENTRIES", 1);
                function.execute(destination);
            }
        } catch (Exception e) {
            failures.add(tableName + " (" + role + "): " + e.getMessage());
        }
    }

    @Override
    public Schema schema() {
        SchemaBuilder builder = new SchemaBuilder(SapConnector.class);

        buildAccountObjectClass(builder);

        if (configuration.isReadTableMode()) {
            buildReadTableObjectClasses(builder);
        } else {
            buildTableObjectClasses(builder);
        }

        buildProfileObjectClass(builder);

        return builder.build();
    }

    private void buildAccountObjectClass(SchemaBuilder builder) {
        ObjectClassInfoBuilder objClassBuilder = new ObjectClassInfoBuilder();
        objClassBuilder.setDescription("SAP user master record");

        try {
            String function = "BAPI_USER_GET_DETAIL";
            getSchemaFromBapiFunction(function, READ_WRITE_PARAMETERS, objClassBuilder, false);
            getSchemaFromBapiFunction(function, readOnlyParams, objClassBuilder, true);
        } catch (Exception e) {
            throw new ConnectorIOException("Error when parse user schema from SAP: " + e, e);
        }
        // __NAME__ and __UID__ is default and was renamed to USERNAME in schema if it's needed
        AttributeInfoBuilder uidAib = new AttributeInfoBuilder(Uid.NAME);
        uidAib.setRequired(true);
        if (this.configuration.getUseNativeNames()) {
            uidAib.setNativeName(USERNAME);
        }
        objClassBuilder.addAttributeInfo(uidAib.build());

        AttributeInfoBuilder nameAib = new AttributeInfoBuilder(Name.NAME);
        if (this.configuration.getUseNativeNames()) {
            nameAib.setNativeName(USERNAME);
        }
        objClassBuilder.addAttributeInfo(nameAib.build());

        sapAttributesType.put(USERNAME, "java.lang.String");
        sapAttributesLength.put(USERNAME, 12);

        objClassBuilder.addAttributeInfo(OperationalAttributeInfos.ENABLE);     // enable / disable - ISLOCKED.LOCAL_LOCK
        objClassBuilder.addAttributeInfo(OperationalAttributeInfos.LOCK_OUT);   // unlock - ISLOCKED.WRNG_LOGON
        objClassBuilder.addAttributeInfo(OperationalAttributeInfos.ENABLE_DATE); // LOGONDATA.GLTGV
        objClassBuilder.addAttributeInfo(OperationalAttributeInfos.DISABLE_DATE); //LOGONDATA.GLTGB

        AttributeInfoBuilder passwordAIB = new AttributeInfoBuilder(OperationalAttributes.PASSWORD_NAME, GuardedString.class);
        passwordAIB.setReadable(false); // write only
        passwordAIB.setReturnedByDefault(false);
        objClassBuilder.addAttributeInfo(passwordAIB.build());
        sapAttributesType.put(BAPIPWD, "java.lang.String");
        sapAttributesLength.put(BAPIPWD, 40);

        // tables
        for (String table : configuration.getTableParameterNames()) {
            AttributeInfoBuilder attributeActivityGroup = new AttributeInfoBuilder(table);
            attributeActivityGroup.setMultiValued(true);
            objClassBuilder.addAttributeInfo(attributeActivityGroup.build());
            // id's from tables
            if (TABLETYPE_PARAMETER_KEYS.containsKey(table)) {
                AttributeInfoBuilder attributeActivityGroupIds = new AttributeInfoBuilder(table + SEPARATOR + TABLETYPE_PARAMETER_KEYS.get(table));
                attributeActivityGroupIds.setMultiValued(true);
                objClassBuilder.addAttributeInfo(attributeActivityGroupIds.build());
            }
        }
        // user_login_infos
        if (this.configuration.getAlsoReadLoginInfo()) {
            boolean readOnly = true;
            objClassBuilder.addAttributeInfo(createAttributeInfo(null, USER_LOGIN_INFO + SEPARATOR + "LAST_LOGON_DATE", Long.class, readOnly));
            objClassBuilder.addAttributeInfo(createAttributeInfo(null, USER_LOGIN_INFO + SEPARATOR + "LOCK_STATUS", String.class, readOnly));
            objClassBuilder.addAttributeInfo(createAttributeInfo(null, USER_LOGIN_INFO + SEPARATOR + "PASSWORD_STATUS", String.class, readOnly));
        }

        builder.defineObjectClass(objClassBuilder.build());
    }

    private void buildTableObjectClasses(SchemaBuilder builder) {
        for (Map.Entry<String, Map<String, Integer>> table : configuration.getTableMetadatas().entrySet()) {
            String alias = table.getKey();
            String tableName = configuration.getTableNames().get(alias);
            Map<String, Integer> columnsMetadata = table.getValue();

            ObjectClassInfoBuilder objClassBuilder = new ObjectClassInfoBuilder();
            objClassBuilder.setType(alias);
            objClassBuilder.setDescription(TABLE_OBJECT_CLASS_DESCRIPTIONS.get(alias));

            for (Map.Entry<String, Integer> column : columnsMetadata.entrySet()) {
                String columnName = column.getKey();
                AttributeInfoBuilder attributeInfoBuilder = new AttributeInfoBuilder(columnName);
                attributeInfoBuilder.setCreateable(false);
                attributeInfoBuilder.setUpdateable(false);
                objClassBuilder.addAttributeInfo(attributeInfoBuilder.build());
            }

            List<SubTableMetadata> subTables = configuration.getSubTablesMetadata().get(alias);
            if (subTables != null) {
                for (SubTableMetadata subTable : subTables) {
                    AttributeInfoBuilder attributeInfoBuilder = new AttributeInfoBuilder(subTable.getVirtualColumnName());
                    attributeInfoBuilder.setCreateable(false);
                    attributeInfoBuilder.setUpdateable(false);
                    attributeInfoBuilder.setMultiValued(true);
                    objClassBuilder.addAttributeInfo(attributeInfoBuilder.build());
                }
            }

            builder.defineObjectClass(objClassBuilder.build());
        }
    }

    private void buildReadTableObjectClasses(SchemaBuilder builder) {
        for (String alias : configuration.getTableNames().keySet()) {
            String tableName = configuration.getTableNames().get(alias);
            ObjectClassInfoBuilder objClassBuilder = new ObjectClassInfoBuilder();
            objClassBuilder.setType(alias);

            List<String> ignores = configuration.getTableIgnores().getOrDefault(alias, Collections.emptyList());
            try {
                ReadTableStructure structure = loadTableStructure(tableName);
                for (ReadTableStructure.Field field : structure.getFields()) {
                    if ("MANDT".equals(field.getName()) || ignores.contains(field.getName())) {
                        continue;
                    }
                    AttributeInfoBuilder attributeInfoBuilder = new AttributeInfoBuilder(field.getName());
                    attributeInfoBuilder.setCreateable(false);
                    attributeInfoBuilder.setUpdateable(false);
                    objClassBuilder.addAttributeInfo(attributeInfoBuilder.build());
                }
            } catch (JCoException e) {
                throw new ConnectorIOException("Error reading structure of table " + tableName + " via "
                        + configuration.getTableReadFunction() + ": " + e.getMessage(), e);
            }

            List<SubTableMetadata> subTables = configuration.getSubTablesMetadata().get(alias);
            if (subTables != null) {
                for (SubTableMetadata subTable : subTables) {
                    AttributeInfoBuilder attributeInfoBuilder = new AttributeInfoBuilder(subTable.getVirtualColumnName());
                    attributeInfoBuilder.setCreateable(false);
                    attributeInfoBuilder.setUpdateable(false);
                    attributeInfoBuilder.setMultiValued(true);
                    objClassBuilder.addAttributeInfo(attributeInfoBuilder.build());
                }
            }

            builder.defineObjectClass(objClassBuilder.build());
        }
    }

    private void buildProfileObjectClass(SchemaBuilder builder) {
        ObjectClassInfoBuilder objClassBuilder = new ObjectClassInfoBuilder();
        objClassBuilder.setType(PROFILE_NAME);
        objClassBuilder.setDescription("SAP authorization profile included in a user master record");

        AttributeInfoBuilder uidAib = new AttributeInfoBuilder(Uid.NAME);
        uidAib.setRequired(true);
        uidAib.setCreateable(false);
        uidAib.setUpdateable(false);
        if (this.configuration.getUseNativeNames()) {
            uidAib.setNativeName(PROFILE_NAME);
        }
        objClassBuilder.addAttributeInfo(uidAib.build());

        AttributeInfoBuilder nameAib = new AttributeInfoBuilder(Name.NAME);
        nameAib.setCreateable(false);
        nameAib.setUpdateable(false);
        if (this.configuration.getUseNativeNames()) {
            nameAib.setNativeName(PROFILE_NAME);
        }
        objClassBuilder.addAttributeInfo(nameAib.build());

        builder.defineObjectClass(objClassBuilder.build());
    }

    private List<String> getAllStructureParameters(JCoParameterList epl) {
        List<String> parameters = new LinkedList<String>();
        JCoListMetaData lmd = epl.getListMetaData();
        for (int i = 0; i < lmd.getFieldCount(); i++) {
            if (lmd.isStructure(i)) {
                parameters.add(lmd.getName(i));
            }
        }

        return parameters;
    }

    private void getSchemaFromBapiFunction(String bapiFunction, String[] parameterList, ObjectClassInfoBuilder objClassBuilder, boolean readOnly) throws JCoException, ClassNotFoundException {
        JCoFunction function = destination.getRepository().getFunction(bapiFunction);
        if (function == null)
            throw new RuntimeException(bapiFunction + " not found in SAP.");

        List<String> parameters = null;
        JCoParameterList epl = function.getExportParameterList();
        if (parameterList == null) {
            LOG.ok("reading all structure parameters from ExportParameterList");
            parameters = getAllStructureParameters(epl);
        } else {
            parameters = Arrays.asList(parameterList);
        }

        for (String param : parameters) {
            JCoStructure structure = epl.getStructure(param);
            JCoRecordMetaData rmd = structure.getRecordMetaData();
//            LOG.ok("STRUCTURE for " + param + ":");
            for (int r = 0; r < rmd.getFieldCount(); r++) {
                String name = rmd.getName(r);
                Integer length = rmd.getLength(r);
                String attrName = param + SEPARATOR + name;
                String className = rmd.getClassNameOfField(r);
                Class classs = null;
                try {
                    classs = Class.forName(className);
                } catch (ClassNotFoundException cnfe) {
                    if (!"byte[]".equals(className)) {
                        LOG.warn("Not supported class type: " + attrName + "\t" + length + "\t" + className + "\t" + rmd.getRecordTypeName(r) + "\t" + rmd.getTypeAsString(r) + ", ex: " + cnfe);
                    }
                }
                if (classs != null && FrameworkUtil.isSupportedAttributeType(classs)) {
                    objClassBuilder.addAttributeInfo(createAttributeInfo(param, attrName, classs, readOnly));
                } else if ("java.util.Date".equals(className)) {
                    objClassBuilder.addAttributeInfo(createAttributeInfo(param, attrName, Long.class, readOnly));
                    LOG.ok(className + " simulated as java.lang.Long over connector for: " + attrName);
                } else if ("byte[]".equals(className)) {
                    objClassBuilder.addAttributeInfo(createAttributeInfo(param, attrName, byte[].class, readOnly));
                } else {
                    objClassBuilder.addAttributeInfo(createAttributeInfo(param, attrName, String.class, readOnly));
                    LOG.warn("TODO: implement better support for " + className + ", attribute " + attrName + " if you need it, I'm using java.lang.String");
                }
                this.sapAttributesLength.put(attrName, length);
                this.sapAttributesType.put(attrName, className);

//                LOG.ok(attrName + "\t" + length + "\t" + className + "\t" + rmd.getRecordTypeName(r) + "\t" + rmd.getTypeAsString(r));
            }
        }
    }


    private AttributeInfo createAttributeInfo(String structure, String attrName, Class classs, boolean readOnly) {
        AttributeInfoBuilder attributeInfoBuilder = new AttributeInfoBuilder(attrName, classs);
        if (readOnly) {
            attributeInfoBuilder.setCreateable(false);
            attributeInfoBuilder.setUpdateable(false);
        } else if (contains(CREATE_ONLY_ATTRIBUTES, structure + SEPARATOR + attrName)) {
            attributeInfoBuilder.setCreateable(true);
            attributeInfoBuilder.setUpdateable(false);
        }

        return attributeInfoBuilder.build();
    }

    @Override
    public FilterTranslator<SapFilter> createFilterTranslator(ObjectClass objectClass, OperationOptions operationOptions) {
        if (objectClass.is(ObjectClass.ACCOUNT_NAME)) {
            return new SapAccountFilterTranslator();
        }
        else {
            return new SapBasicFilterTranslator();
        }
    }

    @Override
    public void executeQuery(ObjectClass objectClass, SapFilter query, ResultsHandler handler, OperationOptions options) {
        LOG.info("executeQuery: {0}, options: {1}, objectClass: {2}", query, options, objectClass);

        if (objectClass.is(ObjectClass.ACCOUNT_NAME)) {

            executeAccountQuery(query, handler, options);

        } else if (objectClass.is(PROFILE_NAME)) {

            executeProfileQuery(query, handler);

        } else {
            String found = null;
            for (String alias : configuration.getTableNames().keySet()) {
                if (objectClass.is(alias)) {
                    found = alias;
                }
            }

            if (found == null) {
                throw new UnsupportedOperationException("Unsupported object class " + objectClass + ", expected one of: " + configuration.getTableNames().keySet());
            }

            if (configuration.isReadTableMode()) {
                executeReadTableQuery(found, query, handler);
            } else {
                executeTableQuery(found, query, handler);
            }
        }

    }

    private void executeProfileQuery(SapFilter query, ResultsHandler handler) {
        try {
            // find all or find by key

            JCoFunction function = destination.getRepository().getFunction("BAPI_HELPVALUES_GET");
            if (function == null)
                throw new RuntimeException("BAPI_HELPVALUES_GET not found in SAP.");

            function.getImportParameterList().setValue("OBJNAME", "USER");
            function.getImportParameterList().setValue("METHOD", "ProfilesAssign");
            function.getImportParameterList().setValue("PARAMETER", "Profiles");
            function.getImportParameterList().setValue("FIELD", BAPIPROF);

            function.execute(destination);

            JCoTable entries = function.getTableParameterList().getTable("VALUES_FOR_FIELD");


            entries.firstRow();
            LOG.ok("Number of entries in input: {0}, filter: {1}", entries.getNumRows(), query != null ? query.getBasicByNameEquals() : "(empty)");
            if (entries.getNumRows() > 0) {
                do {
                    String profile = entries.getString("VALUES");

                    if (query != null && query.getBasicByNameEquals() != null && !profile.equalsIgnoreCase(query.getBasicByNameEquals())) {
                        // TODO: case sensitive or not?
                        // not matched, ignore this
                        continue;
                    }

                    ConnectorObjectBuilder builder = new ConnectorObjectBuilder();
                    builder.setUid(profile);
                    builder.setName(profile);

                    ObjectClass objectClass = new ObjectClass(PROFILE_NAME);
                    builder.setObjectClass(objectClass);

                    ConnectorObject build = builder.build();
                    LOG.ok("ConnectorObject: {0}", build);
                    handler.handle(build);
                } while (entries.nextRow());
            }
        } catch (JCoException e) {
            throw new ConnectorIOException(e.getMessage(), e);
        }
    }

    private void executeTableQuery(String alias, SapFilter query, ResultsHandler handler) {
        String tableName = configuration.getTableNames().get(alias);
        int numRows = 0;
        boolean isFindByKey = query != null && query.getBasicByNameEquals() != null;

        try {
            // find all or find by key

            JCoFunction function = destination.getRepository().getFunction("RFC_GET_TABLE_ENTRIES");
            if (function == null)
                throw new RuntimeException("RFC_GET_TABLE_ENTRIES not found in SAP.");

            function.getImportParameterList().setValue("TABLE_NAME", tableName);

            // find by key
            if (isFindByKey) {
                function.getImportParameterList().setValue("GEN_KEY", query.getBasicByNameEquals()); // this search does not use EQUALS operator but rather something similar to startsWith, also see support 9749
                LOG.ok("query by Key: " + query.getBasicByNameEquals() + " on table: " + tableName);
            }
            // else find all
            function.execute(destination);

            JCoTable entries = function.getTableParameterList().getTable("ENTRIES");

            LOG.info("Entries: " + function.getExportParameterList().getValue("NUMBER_OF_ENTRIES"));

            numRows = entries.getNumRows();
            entries.firstRow();

            if (numRows > 0) {
                boolean shouldContinue = true;
                int handledObjects = 0;
                do {
                    String value = entries.getString("WA");
                    int index = 0;

                    ConnectorObjectBuilder builder = new ConnectorObjectBuilder();
                    List<String> keys = new LinkedList<String>();

                    Map<String, String> rootValues = new LinkedHashMap<>();

                    for (Map.Entry<String, Integer> entry : configuration.getTableMetadatas().get(alias).entrySet()) {
                        String column = entry.getKey();
                        Integer length = entry.getValue();

                        int maxIndex = Math.min(index + length, value.length());
                        String columnValue = value.substring(index, maxIndex).trim();

                        rootValues.put(column, columnValue);

                        // ignore columns, what is selected as :IGNORE
                        if (!configuration.getTableIgnores().get(alias).contains(column)) {
                            addAttr(builder, column, columnValue);
                        }
                        if (configuration.getTableKeys().get(alias).contains(column)) {
                            keys.add(columnValue);
                        }

                        index += length;
                    }

                    StringBuilder concatenatedKey = new StringBuilder();
                    for (String key : keys) {
                        if (concatenatedKey.length() != 0) {
                            concatenatedKey.append(":");
                        }
                        concatenatedKey.append(key);
                    }
                    if (StringUtil.isEmpty(concatenatedKey.toString())) {
                        LOG.warn("ignoring empty key: " + concatenatedKey);
                        continue;
                    }

                    if (isFindByKey && !concatenatedKey.toString().equalsIgnoreCase(query.getBasicByNameEquals())) {
                        // If a specific key is searched and the current row is not the searched one, skip the sub-table queries
                        continue;
                    }

                    builder.setUid(concatenatedKey.toString());
                    builder.setName(concatenatedKey.toString());

                    ObjectClass objectClass = new ObjectClass(alias);
                    builder.setObjectClass(objectClass);

                    if (query != null &&
                        query.getInMemoryFilter() != null &&
                        !query.getInMemoryFilter().accept(builder.build())) {
                        // If an in-memory filter is specified, it has to match. Otherwise the current object should not be returned,
                        continue;
                    }

                    if (configuration.getSubTablesMetadata().containsKey(alias)) {
                        for (SubTableMetadata subTables : configuration.getSubTablesMetadata().get(alias)) {
                            try {
                                builder.addAttribute(subTables.getVirtualColumnName(),
                                                     executeTableSubQuery(concatenatedKey.toString(), subTables,
                                                                          rootValues));
                            } catch (JCoException e) {
                                if ("TABLE_EMPTY".equals(e.getKey())) {
                                    // Workaround to handle empty results
                                    builder.addAttribute(subTables.getVirtualColumnName(), new ArrayList<>());
                                } else {
                                    throw new ConnectorIOException(
                                            "Error during sub-table query for " + subTables.getTableName() + ": " +
                                            e.getMessage(), e);
                                }
                            }
                        }
                    }

                    ConnectorObject build = builder.build();
                    LOG.ok("ConnectorObject: {0}", build);

                    // Only continue the processing, if the caller requests more ConnectorObjects
                    shouldContinue = handler.handle(build);
                    handledObjects++;

                } while (entries.nextRow() && shouldContinue);
                LOG.ok("Finished reading {0} objects of {1} query results", handledObjects, numRows);
            }
        } catch (JCoException e) {
            //there is no other way of checking this
            if("TABLE_EMPTY".equals(e.getKey()))
                return;
            throw new ConnectorIOException(e.getMessage(), e);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // RFC_READ_TABLE / BBP_RFC_READ_TABLE code path (configuration.tableReadFunction != RFC_GET_TABLE_ENTRIES)
    // ---------------------------------------------------------------------------------------------

    private void executeReadTableQuery(String alias, SapFilter query, ResultsHandler handler) {
        String tableName = configuration.getTableNames().get(alias);
        boolean isFindByKey = query != null && query.getBasicByNameEquals() != null;
        try {
            List<String> keyColumns = resolveKeyColumns(alias);
            ReadTableStructure structure = loadTableStructure(tableName);
            List<String> ignores = configuration.getTableIgnores().getOrDefault(alias, Collections.emptyList());

            // output = all columns except MANDT and :IGNORE columns, plus the key columns
            List<String> outputFields = new ArrayList<>();
            for (ReadTableStructure.Field field : structure.getFields()) {
                String name = field.getName();
                if ("MANDT".equals(name) || ignores.contains(name)) {
                    continue;
                }
                outputFields.add(name);
            }
            for (String key : keyColumns) {
                if (!outputFields.contains(key)) {
                    outputFields.add(key);
                }
            }

            // sub-tables join on their MATCH columns and on any <rootAlias>.<field> WHERE references, so
            // make sure those root fields are fetched on the root row
            List<SubTableMetadata> subTables = configuration.getSubTablesMetadata().getOrDefault(alias, Collections.emptyList());
            for (SubTableMetadata subTable : subTables) {
                for (TableColumnDefinition column : subTable.getColumns()) {
                    if (column.getMode() == TableColumnDefinition.Mode.MATCH && !outputFields.contains(column.getColumnName())) {
                        outputFields.add(column.getColumnName());
                    }
                }
                for (String rootField : subTable.getRootFieldReferences()) {
                    if (!outputFields.contains(rootField)) {
                        outputFields.add(rootField);
                    }
                }
            }

            String where = buildWhere(alias, keyColumns, query);
            List<Map<String, String>> rows = readTableData(tableName, outputFields, where);

            ObjectClass objectClass = new ObjectClass(alias);
            boolean shouldContinue = true;
            int handledObjects = 0;
            for (Map<String, String> row : rows) {
                if (!shouldContinue) {
                    break;
                }

                StringBuilder concatenatedKey = new StringBuilder();
                for (String key : keyColumns) {
                    if (concatenatedKey.length() != 0) {
                        concatenatedKey.append(":");
                    }
                    concatenatedKey.append(row.getOrDefault(key, ""));
                }
                if (StringUtil.isEmpty(concatenatedKey.toString())) {
                    LOG.warn("ignoring empty key for table {0}", tableName);
                    continue;
                }
                // RFC_READ_TABLE filters exactly, but for composite keys we only filter server-side on a
                // single key column, so re-check the concatenated key here as well.
                if (isFindByKey && !concatenatedKey.toString().equalsIgnoreCase(query.getBasicByNameEquals())) {
                    continue;
                }

                ConnectorObjectBuilder builder = new ConnectorObjectBuilder();
                builder.setObjectClass(objectClass);
                builder.setUid(concatenatedKey.toString());
                builder.setName(concatenatedKey.toString());
                for (Map.Entry<String, String> entry : row.entrySet()) {
                    // columns fetched only for a sub-table join (a MATCH column or a <rootAlias>.<field>
                    // WHERE reference) may be marked :IGNORE; they must not be emitted as attributes -
                    // they are deliberately not part of the schema either.
                    if (ignores.contains(entry.getKey())) {
                        continue;
                    }
                    addAttr(builder, entry.getKey(), entry.getValue());
                }

                if (query != null && query.getInMemoryFilter() != null
                        && !query.getInMemoryFilter().accept(builder.build())) {
                    continue;
                }

                for (SubTableMetadata subTable : subTables) {
                    try {
                        builder.addAttribute(subTable.getVirtualColumnName(), executeReadTableSubQuery(subTable, row));
                    } catch (JCoException e) {
                        if ("TABLE_EMPTY".equals(e.getKey())) {
                            builder.addAttribute(subTable.getVirtualColumnName(), new ArrayList<>());
                        } else {
                            throw new ConnectorIOException(
                                    "Error during sub-table query for " + subTable.getTableName() + ": " + e.getMessage(), e);
                        }
                    }
                }

                ConnectorObject build = builder.build();
                LOG.ok("ConnectorObject: {0}", build);
                shouldContinue = handler.handle(build);
                handledObjects++;
            }
            LOG.ok("Finished reading {0} objects of {1} query results", handledObjects, rows.size());
        } catch (JCoException e) {
            if ("TABLE_EMPTY".equals(e.getKey())) {
                return;
            }
            throw new ConnectorIOException(e.getMessage(), e);
        }
    }

    private JCoFunction getReadTableFunction() throws JCoException {
        String functionName = configuration.getTableReadFunction();
        JCoFunction function = destination.getRepository().getFunction(functionName);
        if (function == null) {
            throw new RuntimeException(functionName + " not found in SAP.");
        }
        return function;
    }

    /** Reads the field layout of a table (all columns) without fetching any data (NO_DATA); cached per instance. */
    private ReadTableStructure loadTableStructure(String tableName) throws JCoException {
        ReadTableStructure cached = tableStructureCache.get(tableName);
        if (cached != null) {
            return cached;
        }
        JCoFunction function = getReadTableFunction();
        function.getImportParameterList().setValue("QUERY_TABLE", tableName);
        function.getImportParameterList().setValue("NO_DATA", "X");
        function.execute(destination);
        ReadTableStructure structure = new ReadTableStructure(function.getTableParameterList().getTable("FIELDS"));
        tableStructureCache.put(tableName, structure);
        return structure;
    }

    /**
     * Reads {@code outputFields} of {@code tableName}, optionally filtered by {@code whereClause}.
     * Prefers the unlimited ET_DATA output and server-side sort when the system supports them, and
     * falls back to the fixed-width DATA work area otherwise. Returns one column-&gt;value map per row.
     */
    private List<Map<String, String>> readTableData(String tableName, List<String> outputFields, String whereClause) throws JCoException {
        JCoFunction function = getReadTableFunction();
        JCoParameterList imports = function.getImportParameterList();
        imports.setValue("QUERY_TABLE", tableName);

        if (imports.getListMetaData().hasField("USE_ET_DATA_4_RETURN")) {
            imports.setValue("USE_ET_DATA_4_RETURN", "X");
        }
        if (imports.getListMetaData().hasField("GET_SORTED")) {
            imports.setValue("GET_SORTED", "X");
        }

        setOptions(function, whereClause);

        JCoTable fieldsIn = function.getTableParameterList().getTable("FIELDS");
        if (outputFields != null) {
            for (String field : outputFields) {
                fieldsIn.appendRow();
                fieldsIn.setValue("FIELDNAME", field);
            }
        }

        function.execute(destination);

        ReadTableStructure structure = new ReadTableStructure(function.getTableParameterList().getTable("FIELDS"));

        boolean useEtData = function.getExportParameterList() != null
                && function.getExportParameterList().getListMetaData().hasField("ET_DATA");
        JCoTable data = useEtData
                ? function.getExportParameterList().getTable("ET_DATA")
                : function.getTableParameterList().getTable("DATA");

        List<Map<String, String>> rows = new ArrayList<>();
        if (data.getNumRows() > 0) {
            data.firstRow();
            do {
                Map<String, String> row = new LinkedHashMap<>();
                if (useEtData) {
                    // ET_DATA: one record per row in field LINE, columns separated by 0x1E (record separator)
                    String raw = data.getString("LINE");
                    String[] values = raw.split("\\x1E", -1);
                    List<ReadTableStructure.Field> fields = structure.getFields();
                    for (int i = 0; i < fields.size(); i++) {
                        row.put(fields.get(i).getName(), i < values.length ? values[i].trim() : "");
                    }
                } else {
                    // legacy DATA: fixed-width image in field WA, sliced by the returned FIELDS offset/length
                    String raw = data.getString("WA");
                    for (ReadTableStructure.Field field : structure.getFields()) {
                        int start = Math.min(field.getOffset(), raw.length());
                        int end = Math.min(field.getOffset() + field.getLength(), raw.length());
                        row.put(field.getName(), raw.substring(start, end).trim());
                    }
                }
                rows.add(row);
            } while (data.nextRow());
        }
        return rows;
    }

    private void setOptions(JCoFunction function, String whereClause) {
        if (StringUtil.isBlank(whereClause)) {
            return;
        }
        JCoTable options = function.getTableParameterList().getTable("OPTIONS");
        // OPTIONS.TEXT is CHAR72. Two stages, to stay close to the long-proven behaviour:
        //   1) break at AND/OR boundaries (AND/OR must be upper case), as before - each logical
        //      sub-expression keeps its own row, which is what worked reliably in practice;
        //   2) only a segment that is STILL longer than 72 characters is hard-wrapped, splitting on
        //      whitespace OUTSIDE quoted literals so no field name, operator or (possibly space-
        //      containing) quoted value is cut across a row boundary.
        for (String segment : whereClause.replaceAll("[\\r\\n]+", " ").split("(?<=\\s(AND|OR)\\s)")) {
            if (segment.trim().isEmpty()) {
                continue;
            }
            if (segment.length() <= 72) {
                options.appendRow();
                options.setValue("TEXT", segment);
            } else {
                appendWrapped(options, segment);
            }
        }
    }

    /**
     * Appends {@code text} onto one or more &lt;=72-character OPTIONS rows, splitting only on whitespace
     * that is OUTSIDE single-quoted literals (via {@link #splitOutsideQuotes}) so no token or
     * space-containing quoted value is cut across a row boundary. A single token longer than 72
     * characters cannot be represented and is emitted on its own row (SAP then reports the error).
     */
    private void appendWrapped(JCoTable options, String text) {
        StringBuilder line = new StringBuilder();
        for (String token : splitOutsideQuotes(text)) {
            if (line.length() == 0) {
                line.append(token);
            } else if (line.length() + 1 + token.length() <= 72) {
                line.append(' ').append(token);
            } else {
                options.appendRow();
                options.setValue("TEXT", line.toString());
                line.setLength(0);
                line.append(token);
            }
        }
        if (line.length() > 0) {
            options.appendRow();
            options.setValue("TEXT", line.toString());
        }
    }

    /**
     * Splits {@code where} on whitespace, but treats text inside single quotes as opaque so a quoted
     * value containing spaces (or an SQL {@code ''} escape) stays in one token. Used to wrap the WHERE
     * into the 72-character OPTIONS rows without ever cutting a token in half.
     */
    private static List<String> splitOutsideQuotes(String where) {
        List<String> tokens = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuote = false;
        for (int i = 0; i < where.length(); i++) {
            char c = where.charAt(i);
            if (c == '\'') {
                inQuote = !inQuote; // an '' escape toggles twice -> net inside, which is correct
                current.append(c);
            } else if (Character.isWhitespace(c) && !inQuote) {
                if (current.length() > 0) {
                    tokens.add(current.toString());
                    current.setLength(0);
                }
            } else {
                current.append(c);
            }
        }
        if (current.length() > 0) {
            tokens.add(current.toString());
        }
        return tokens;
    }

    private String buildWhere(String alias, List<String> keyColumns, SapFilter query) {
        String configWhere = configuration.getTableWhere().get(alias);
        String filterWhere = null;
        if (query != null && query.getBasicByNameEquals() != null && keyColumns.size() == 1) {
            filterWhere = keyColumns.get(0) + " = '" + query.getBasicByNameEquals().replace("'", "''") + "'";
        }
        if (StringUtil.isBlank(configWhere)) {
            return filterWhere;
        }
        if (filterWhere == null) {
            return configWhere;
        }
        return "( " + configWhere + " ) AND ( " + filterWhere + " )";
    }

    /** Key columns: a {@code :KEY} override from the configuration, else the DDIC primary key (MANDT dropped). Cached per instance. */
    private List<String> resolveKeyColumns(String alias) throws JCoException {
        List<String> cached = tableKeyCache.get(alias);
        if (cached != null) {
            return cached;
        }
        List<String> override = configuration.getTableKeys().get(alias);
        if (override != null && !override.isEmpty()) {
            tableKeyCache.put(alias, override);
            return override;
        }
        String tableName = configuration.getTableNames().get(alias);
        List<String> ddicKeys = readDdicKeys(tableName);
        if (ddicKeys.isEmpty()) {
            throw new ConfigurationException("Cannot determine key columns for table " + tableName
                    + " from DDIC (DD03L). Please mark a key column with :KEY in the 'tables' configuration.");
        }
        tableKeyCache.put(alias, ddicKeys);
        return ddicKeys;
    }

    private List<String> readDdicKeys(String tableName) throws JCoException {
        String where = "TABNAME = '" + tableName + "' AND KEYFLAG = 'X' AND AS4LOCAL = 'A'";
        List<Map<String, String>> rows = readTableData("DD03L", Arrays.asList("FIELDNAME", "POSITION"), where);
        rows.sort(Comparator.comparingInt(r -> parseIntSafe(r.get("POSITION"))));
        List<String> keys = new ArrayList<>();
        for (Map<String, String> row : rows) {
            String fieldName = row.get("FIELDNAME");
            if (fieldName == null || fieldName.isEmpty() || "MANDT".equals(fieldName)) {
                continue;
            }
            if (!keys.contains(fieldName)) {
                keys.add(fieldName);
            }
        }
        return keys;
    }

    private static int parseIntSafe(String value) {
        try {
            return Integer.parseInt(value.trim());
        } catch (Exception e) {
            return Integer.MAX_VALUE;
        }
    }

    /**
     * RFC_READ_TABLE sub-query: for a single root row, fetch the related rows of {@code metadata.getTableName()}.
     * MATCH columns become a WHERE join on the root row's value, ("value") filter constants and the optional
     * trailing WHERE are ANDed on, and the OUTPUT columns are read back and formatted (XML/TSV) - one value per row.
     */
    private List<String> executeReadTableSubQuery(SubTableMetadata metadata, Map<String, String> rootValues) throws JCoException {
        List<String> conditions = new ArrayList<>();
        List<String> outputFields = new ArrayList<>();
        for (TableColumnDefinition column : metadata.getColumns()) {
            if (column.getMode() == TableColumnDefinition.Mode.MATCH) {
                conditions.add(equalsCondition(column.getColumnName(), rootValues.getOrDefault(column.getColumnName(), "")));
            } else if (column.getMode() == TableColumnDefinition.Mode.OUTPUT) {
                outputFields.add(column.getColumnName());
            }
            if (column.getFilterConstant() != null) {
                conditions.add(equalsCondition(column.getColumnName(), column.getFilterConstant()));
            }
        }
        String resolvedWhere = metadata.resolveWhere(rootValues);
        if (!StringUtil.isBlank(resolvedWhere)) {
            conditions.add("( " + resolvedWhere + " )");
        }
        String where = String.join(" AND ", conditions);

        List<Map<String, String>> rows = readTableData(metadata.getTableName(), outputFields, where);

        List<String> values = new ArrayList<>();
        for (Map<String, String> row : rows) {
            Map<String, String> outputs = new LinkedHashMap<>();
            for (TableColumnDefinition column : metadata.getColumns()) {
                if (column.getMode() == TableColumnDefinition.Mode.OUTPUT) {
                    outputs.put(column.getColumnName(), row.getOrDefault(column.getColumnName(), ""));
                }
            }
            values.add(formatSubRow(metadata.getFormat(), outputs));
        }
        return values;
    }

    private static String equalsCondition(String column, String value) {
        return column + " = '" + value.replace("'", "''") + "'";
    }

    /** Formats one sub-table result row (its OUTPUT columns, in config order) as XML or TSV. */
    private String formatSubRow(SubTableMetadata.Format format, Map<String, String> outputs) {
        if (format == SubTableMetadata.Format.XML) {
            try (StringWriter writer = new StringWriter()) {
                if (xmlTransformer == null) {
                    xmlTransformer = TransformerFactory.newInstance().newTransformer();
                }
                Document document = DocumentBuilderFactory.newInstance().newDocumentBuilder().newDocument();
                Element root = document.createElement("item");
                document.appendChild(root);
                for (Map.Entry<String, String> entry : outputs.entrySet()) {
                    Element item = document.createElement(entry.getKey());
                    item.appendChild(document.createTextNode(entry.getValue()));
                    root.appendChild(item);
                }
                xmlTransformer.transform(new DOMSource(document), new StreamResult(writer));
                return writer.toString();
            } catch (TransformerException | ParserConfigurationException | IOException e) {
                throw new ConnectorIOException("Could not format row as XML: " + e.getMessage(), e);
            }
        }
        // TSV
        StringBuilder row = new StringBuilder();
        for (String value : outputs.values()) {
            if (row.length() != 0) {
                row.append("\t");
            }
            row.append(value);
        }
        return row.toString();
    }

    private List<String> executeTableSubQuery(String queryKey, SubTableMetadata metadata, Map<String, String> rootValues) throws JCoException {
        JCoFunction function = destination.getRepository().getFunction("RFC_GET_TABLE_ENTRIES");
        if (function == null) {
            throw new RuntimeException("RFC_GET_TABLE_ENTRIES not found in SAP.");
        }

        // this search does not use EQUALS operator but rather something similar to startsWith, also see support 9749
        function.getImportParameterList().setValue("TABLE_NAME", metadata.getTableName());
        function.getImportParameterList().setValue("GEN_KEY", queryKey);
        LOG.ok("sub-query by key: " + queryKey + " on table: " + metadata.getTableName());

        function.execute(destination);

        JCoTable entries = function.getTableParameterList().getTable("ENTRIES");
        LOG.info("Entries: " + function.getExportParameterList().getValue("NUMBER_OF_ENTRIES"));

        int numRows = entries.getNumRows();
        entries.firstRow();
        List<String> values = new ArrayList<>();

        if (numRows > 0) {
            do {
                String value = entries.getString("WA");

                Map<String, String> columnValues = new LinkedHashMap<>();
                boolean matches = true;

                for (TableColumnDefinition column : metadata.getColumns()) {
                    int minIndex = Math.min(column.getOffset(), value.length());
                    int maxIndex = Math.min(column.getOffset() + column.getLength(), value.length());
                    String columnValue = value.substring(minIndex, maxIndex).trim();

                    if (column.getFilterConstant() != null && !column.getFilterConstant().equals(columnValue)) {
                        matches = false;
                    }
                    if (column.getMode() == TableColumnDefinition.Mode.OUTPUT) {
                        columnValues.put(column.getColumnName(), columnValue);
                    } else if(column.getMode() == TableColumnDefinition.Mode.MATCH) {
                        if (!rootValues.getOrDefault(column.getColumnName(), "").equals(columnValue)) {
                            matches = false;
                        }
                    }
                }

                if (!matches) {
                    // There might be rows, that should not be included.
                    // The reason for possibility is the query method (similar to startsWith see support 9749).
                    // If one object has a key that is the prefix of another object's key, both results would be included.
                    // Example:
                    //   Role 1: ROLE_DEVELOPER
                    //   Role 2: ROLE_DEVELOPER_READ
                    // Searching in any table for "ROLE_DEVELOPER" will also return all rows that belong to "ROLE_DEVELOPER_READ"
                    continue;
                }

                values.add(formatSubRow(metadata.getFormat(), columnValues));

            } while (entries.nextRow());
        }

        return values;
    }

    private void executeAccountQuery(SapFilter query, ResultsHandler handler, OperationOptions options) {
        try {
            // find by NAME (or UID - same as name)
            if (query != null && query.byNameEquals() != null) {

                JCoFunction function = destination.getRepository().getFunction("BAPI_USER_GET_DETAIL");
                function.getImportParameterList().setValue(USERNAME, query.byNameEquals());
                executeFunction(function);

                JCoFunction userLoginInfoFunc = runUserLoginInfoFunction(query.byNameEquals());

                ConnectorObject connectorObject = convertUserToConnectorObject(function, userLoginInfoFunc);
                handler.handle(connectorObject);

            } // find by name contains
            else if (query != null && query.byNameContains() != null) {
                JCoFunction function = destination.getRepository().getFunction("BAPI_USER_GETLIST");
                JCoTable exp = function.getTableParameterList().getTable("SELECTION_EXP");
                exp.appendRow();
                exp.setValue("PARAMETER", USERNAME);
                exp.setValue("OPTION", "CP");
                exp.setValue("LOW", query.byNameContains());

                executeFunction(function);

                JCoTable userList = function.getTableParameterList().getTable("USERLIST");
                LOG.info("Number of users to read details: " + userList.getNumRows());
                int count = 0;
                if (userList.getNumRows() > 0) {
                    do {
                        if (++count % 10 == 0) {
                            LOG.ok("processing " + count + "/" + userList.getNumRows());
                        }
                        JCoFunction functionDetail = destination.getRepository().getFunction("BAPI_USER_GET_DETAIL");
                        functionDetail.getImportParameterList().setValue(USERNAME, userList.getString(USERNAME));

                        executeFunction(functionDetail);

                        JCoFunction userLoginInfoFunc = runUserLoginInfoFunction(userList.getString(USERNAME));

                        ConnectorObject connectorObject = convertUserToConnectorObject(functionDetail, userLoginInfoFunc);
                        boolean finish = !handler.handle(connectorObject);
                        if (finish)
                            break;

                    } while (userList.nextRow());
                }

                // find all or advanced filtering
            } else {
                JCoFunction function = destination.getRepository().getFunction("BAPI_USER_GETLIST");

                final Integer pageSize = options == null ? null : options.getPageSize(); // 0 = return all
                if (pageSize != null && pageSize > 0) {
                    // Paged Search
                    final Integer pagedResultsOffset =
                            null != options.getPagedResultsOffset() ? Math.max(0, options
                                    .getPagedResultsOffset()) : 0;
                    function.getImportParameterList().setValue("MAX_ROWS", pagedResultsOffset + pageSize);
                    
                    prepareFilters(function, addBaseToAccountQuery(baseAccountQuery, query));
                    LOG.ok("SELECTION_EXP: " + function.getTableParameterList().getTable("SELECTION_EXP").toXML());
                    executeFunction(function);
                    JCoTable userList = function.getTableParameterList().getTable("USERLIST");
                    LOG.info("Number of users to read details: " + pageSize + ", offset: " + pagedResultsOffset + ", returned from SAP: " + userList.getNumRows());

                    int index = 0;
                    int handled = 0;
                    if (userList.getNumRows() > 0) {
                        do {
                            if (pagedResultsOffset > index) {
                                index++;
                                continue;
                            }

                            if (handled >= pageSize) {
                                break;
                            }

                            if (handled % 10 == 0) {
                                LOG.ok("processing " + handled + "/" + pageSize);
                            }

                            JCoFunction functionDetail = destination.getRepository().getFunction("BAPI_USER_GET_DETAIL");
                            functionDetail.getImportParameterList().setValue(USERNAME, userList.getString(USERNAME));

                            executeFunction(functionDetail);

                            JCoFunction userLoginInfoFunc = runUserLoginInfoFunction(userList.getString(USERNAME));

                            ConnectorObject connectorObject = convertUserToConnectorObject(functionDetail, userLoginInfoFunc);
                            if (handler.handle(connectorObject)) {
                                handled++;
                            } else {
                                LOG.ok("finishing read");
                                break;
                            }
                        } while (userList.nextRow());
                    }

                } else {
                    // not paged search
                    prepareFilters(function, addBaseToAccountQuery(baseAccountQuery, query));
                    LOG.ok("SELECTION_EXP: " + function.getTableParameterList().getTable("SELECTION_EXP").toXML());
                    executeFunction(function);
                    JCoTable userList = function.getTableParameterList().getTable("USERLIST");
                    LOG.info("Number of users to read details: " + userList.getNumRows());
                    int count = 0;
                    if (userList.getNumRows() > 0) {
                        do {
                            if (++count % 10 == 0) {
                                LOG.ok("processing " + count + "/" + userList.getNumRows());
                            }
                            JCoFunction functionDetail = destination.getRepository().getFunction("BAPI_USER_GET_DETAIL");
                            functionDetail.getImportParameterList().setValue(USERNAME, userList.getString(USERNAME));

                            executeFunction(functionDetail);

                            JCoFunction userLoginInfoFunc = runUserLoginInfoFunction(userList.getString(USERNAME));

                            ConnectorObject connectorObject = convertUserToConnectorObject(functionDetail, userLoginInfoFunc);
                            boolean finish = !handler.handle(connectorObject);
                            if (finish) {
                                LOG.ok("finishing read");
                                break;
                            }

                        } while (userList.nextRow());
                    }
                }
            }

        } catch (ConnectorException e) {
            // known exceptions - don't change exception type
            throw e;
        } catch (Exception e) {
            // not known exceptions, change it to ConnectorIOException to show error message in midPoint
            throw new ConnectorIOException(e.getMessage(), e);
        }
    }
    
    private SapFilter addBaseToAccountQuery(SapFilter baseQuery, SapFilter accountQuery) {
    	if (accountQuery == null) {
    		return baseQuery;
    	} else if(baseQuery == null) {
    		return accountQuery;
    	} else {
    		if(SapFilter.LOGICAL_AND.equals(accountQuery.getLogicalOperation())) {
    			// add the baseQuery as one more expression to filter
    			// if added as a new binary AND operation only, SAP complains 
    			// '01615 - Logical operation and arity are only supported in the first line'
    			List<SapFilter> andExpressions = new ArrayList<>();
    			andExpressions.add(baseQuery);
    			andExpressions.addAll(accountQuery.getExpressions());
    			
    			// do not mess with the original value
    			SapFilter result = new SapFilter();
    			result.setField(accountQuery.getField());
    			result.setParameter(accountQuery.getParameter());
    			result.setLogicalOperation(accountQuery.getLogicalOperation());
    			result.setOption(accountQuery.getOption());

    			result.setExpressions(andExpressions);
    			
    			return result;
    		} else {
    			// this may only work for account query which is not a logical OR already
    			// but my client does not support OR queries to test
    			// may lead to '01615 - Logical operation and arity are only supported in the first line' error
        		SapFilter result = new SapFilter();
        		result.setLogicalOperation(SapFilter.LOGICAL_AND);
        		result.setArity(2);
        		result.setExpressions(Arrays.asList(baseQuery, accountQuery));
        		
        		return result;
    		}
    	}
    }

    private void prepareFilters(JCoFunction function, SapFilter query) {

        if (query == null) {
            return; // empty filter
        }

        JCoTable exp = function.getTableParameterList().getTable("SELECTION_EXP");
        exp.appendRow();

        if (query.getLogicalOperation() != null) {
            exp.setValue("LOGOP", query.getLogicalOperation());
            exp.setValue("ARITY", query.getArity());

            for (SapFilter expr : query.getExpressions()) {
                prepareFilters(function, expr);
            }
        }
        else {
            exp.setValue("PARAMETER", query.getParameter());
            exp.setValue("OPTION", query.getOption());
            if (query.getField() != null) {
                exp.setValue("FIELD", query.getField());
            }
            exp.setValue("LOW", query.getValue());
        }
    }

    private JCoFunction runUserLoginInfoFunction(String userName) throws JCoException {
        if (!this.configuration.getAlsoReadLoginInfo()) {
            return null;
        }

        JCoFunction function = destination.getRepository().getFunction("SUSR_GET_ADMIN_USER_LOGIN_INFO");
        function.getImportParameterList().setValue("USERID", userName);

        executeFunction(function);

        return function;
    }

    private List<String> executeFunction(JCoFunction function) throws JCoException {
        function.execute(destination);

        return parseReturnMessages(function);
    }

    private void getDataFromBapiFunction(JCoFunction function, String[] parameterList, ConnectorObjectBuilder builder) throws JCoException {
        List<String> parameters = null;
        JCoParameterList epl = function.getExportParameterList();
        if (parameterList == null) {
            LOG.ok("reading all structure parameters from ExportParameterList");
            parameters = getAllStructureParameters(epl);
        } else {
            parameters = Arrays.asList(parameterList);
        }

        for (String param : parameters) {
            JCoStructure structure = epl.getStructure(param);
            JCoRecordMetaData rmd = structure.getRecordMetaData();
//            LOG.ok("reading data from STRUCTURE"+param);
            for (int r = 0; r < rmd.getFieldCount(); r++) {
                String name = rmd.getName(r);
                String className = rmd.getClassNameOfField(r);
                String attrName = param + SEPARATOR + name;
                boolean initialized = structure.isInitialized(name);
                if (initialized) // maybe not null? (not :()
                {
                    if ("java.lang.String".equals(className)) {
                        addAttr(builder, attrName, structure.getString(name));
                    } else if ("java.util.Date".equals(className)) {
                        addAttr(builder, attrName, structure.getDate(name));
                    } else if ("java.math.BigDecimal".equals(className)) {
                        addAttr(builder, attrName, structure.getBigDecimal(name));
                    } else if ("byte[]".equals(className)) {
                        addAttr(builder, attrName, structure.getByteArray(name));
                    } else {
                        addAttr(builder, attrName, structure.getString(name));
                        LOG.warn("TODO: implement better className: " + className + " for attribute: " + attrName);
                    }
                }
            }
        }
    }
    
    private ConnectorObject convertUserToConnectorObject(JCoFunction function, JCoFunction userLoginInfoFunc) throws JCoException, TransformerException, ParserConfigurationException {
        String userName = function.getImportParameterList().getString(USERNAME);

        ConnectorObjectBuilder builder = new ConnectorObjectBuilder();
        builder.setUid(userName);
        builder.setName(userName);

        getDataFromBapiFunction(function, READ_WRITE_PARAMETERS, builder);
        getDataFromBapiFunction(function, readOnlyParams, builder);

        JCoStructure islocked = function.getExportParameterList().getStructure("ISLOCKED");
        boolean considerGlobalLock = configuration.getConsiderGlobalLock();
        Boolean enabled = isAccountEnabled(islocked, considerGlobalLock); 
        
        addAttr(builder, OperationalAttributes.ENABLE_NAME, enabled);
        // we don't have BAPI method to unlock only this
        Boolean lock_out = "L".equals(islocked.getString("WRNG_LOGON")); // U - unlocked, L - locked
        addAttr(builder, OperationalAttributes.LOCK_OUT_NAME, lock_out);

        JCoStructure logonData = function.getExportParameterList().getStructure("LOGONDATA");
        Date gltgv = logonData.getDate(GLTGV);
        addAttr(builder, OperationalAttributes.ENABLE_DATE_NAME, gltgv == null ? null : gltgv.getTime());
        Date gltgb = logonData.getDate(GLTGB);
        addAttr(builder, OperationalAttributes.DISABLE_DATE_NAME, gltgb == null ? null : gltgb.getTime());

        // tables and his id's
        for (String tableName : configuration.getTableParameterNames()) {
            Table table = new Table(function.getTableParameterList().getTable(tableName));
            if(configuration.getHideIndirectActivitygroups() && ACTIVITYGROUPS.equals(tableName)){
                table.getValues().removeIf(entry -> StringUtil.isNotBlank(entry.getByAttribute("ORG_FLAG")));
            }
            builder.addAttribute(AttributeBuilder.build(tableName, table.getXmls()));
            if (TABLETYPE_PARAMETER_KEYS.containsKey(tableName)) {
                String attribute = TABLETYPE_PARAMETER_KEYS.get(tableName);
                builder.addAttribute(AttributeBuilder.build(tableName + SEPARATOR + TABLETYPE_PARAMETER_KEYS.get(tableName), table.getIds(attribute)));
            }
        }

        if (userLoginInfoFunc != null) {
            JCoParameterList epl = userLoginInfoFunc.getExportParameterList();

            Date lastLogonDate = epl.getDate("LAST_LOGON_DATE");
            addAttr(builder, USER_LOGIN_INFO + SEPARATOR + "LAST_LOGON_DATE", lastLogonDate == null ? null : lastLogonDate.getTime());
            addAttr(builder, USER_LOGIN_INFO + SEPARATOR + "LOCK_STATUS", epl.getString("LOCK_STATUS"));
            addAttr(builder, USER_LOGIN_INFO + SEPARATOR + "PASSWORD_STATUS", epl.getString("PASSWORD_STATUS"));
        }

        ConnectorObject connectorObject = builder.build();

        LOG.ok("convertUserToConnectorObject, user: {0}, connectorObject: {1}",
                userName, connectorObject);

        return connectorObject;
    }

	private boolean isAccountEnabled(JCoStructure islocked, boolean considerGlobalLock) {
		// U - unlocked, L - locked
		return "U".equals(islocked.getString(LOCAL_LOCK)) && 
        		( ! considerGlobalLock || "U".equals(islocked.getString(GLOBAL_LOCK)));
	}

    public List<String> parseReturnMessages(JCoFunction function) {

        JCoParameterList tpl = function.getTableParameterList();

        if (tpl == null)
            return null;

        JCoTable returnList = tpl.getTable("RETURN");
        boolean error = false;
        boolean warning = false;
        List<String> ret = new LinkedList<String>();
        List<String> softErrCodes = Arrays.asList(this.configuration.getNonFatalErrorCodes());

        returnList.firstRow();
        if (returnList.getNumRows() > 0) {
            do {
                String message = returnList.getString("MESSAGE");
                String type = returnList.getString("TYPE");
                String number = returnList.getString("NUMBER");

                if ("E".equals(type)) {
                    error = true;
                    if ("224".equals(number)) { // User XXX already exists , alternative is BAPI_USER_EXISTENCE_CHECK function
                        throw new AlreadyExistsException(message + ", RETURN: " + returnList.toXML());
                    }
                    if ("124".equals(number)) { // User XXX does not exist
                        throw new UnknownUidException(message + ", RETURN: " + returnList.toXML());
                    }
                    if ("187".equals(number)) { // Password is not long enough (minimum length: 8 characters)
                        throw handlePasswordException (new InvalidPasswordException(message + ", RETURN: " + returnList.toXML()));
                    }
                    if ("290".equals(number)) { // Please enter an initial password
                        throw handlePasswordException (new InvalidPasswordException(message + ", RETURN: " + returnList.toXML()));
                    }

                    // check if return code is considered as soft schema error by the connector configuration:
                    if (softErrCodes.stream().anyMatch(err -> err.equals(number))) {
                        throw new InvalidAttributeValueException(message + ", RETURN: " + returnList.toXML());
                    }

                } else if ("W".equals(type)) {
                    warning = true;
                }
                ret.add(type + ":" + number + ":" + message);
            } while (returnList.nextRow());
        }

        if (error) {
            throw new ConnectorException(ret + ", XML representation: \n" + tpl.toXML());
        } else if (warning) {
            if (configuration != null && configuration.getFailWhenWarning()) {
                throw new ConnectorException(ret + ", XML representation: \n" + tpl.toXML());
            } else {
                LOG.warn("SAP returns warning, but was ignored (failWhenWarning != true) : " + ret);
            }
        }

        LOG.ok("Return messages: " + ret + " for function: " + function.getName());
        return ret;
    }

    private <T> void addAttr(ConnectorObjectBuilder builder, String attrName, T attrVal) {
        // null value or "" (empty string) we don't return
        boolean isNull = false;
        if (attrVal == null) {
            isNull = true;
        } else if (attrVal instanceof String && StringUtil.isEmpty((String) attrVal)) {
            isNull = true;
        }

        if (!isNull) {
            if (attrVal instanceof Date) {
                builder.addAttribute(attrName, ((Date) attrVal).getTime());
            } else if (attrVal instanceof byte[]) {
                builder.addAttribute(attrName, ((byte[]) attrVal));
            } else {
                builder.addAttribute(attrName, attrVal);
            }
        }
    }


    @Override
    public Uid create(ObjectClass objectClass, Set<Attribute> attributes, OperationOptions options) {
        if (objectClass.is(ObjectClass.ACCOUNT_NAME)) {    // __ACCOUNT__
            boolean needRollback = false;
            try {
                if (configuration.getUseTransaction()) {
                    JCoContext.begin(destination);
                }

                Uid uid = createUser(attributes);

                if (configuration.getUseTransaction()) {
                    transactionCommit();
                }

                return uid;

            } catch (ConnectorException ce) {
                if (configuration.getUseTransaction()) {
                    needRollback = true;
                }
                throw ce; // handled in framework
            } catch (Exception e) {
                if (configuration.getUseTransaction()) {
                    needRollback = true;
                }
                // need to recreate
                throw new ConnectorIOException(e.getMessage(), e);
            } finally {
                if (configuration.getUseTransaction()) {
                    try {
                        if (needRollback) {
                            transactionRollback();
                        }
                    } catch (JCoException e) {
                        LOG.warn(e, e.toString());
                    }
                    try {
                        JCoContext.end(destination);
                    } catch (JCoException e) {
                        LOG.warn(e, e.toString());
                    }
                }
            }
        } else {
            throw new UnsupportedOperationException("Unsupported object class " + objectClass);
        }
    }

    private Uid createUser(Set<Attribute> attributes) throws JCoException, ClassNotFoundException,
            TransformerException {
        LOG.info("createUser attributes: {0}", attributes);

        JCoFunction function = destination.getRepository().getFunction("BAPI_USER_CREATE1");
        if (function == null)
            throw new RuntimeException("BAPI_USER_CREATE1 not found in SAP.");

        String userName = getStringAttr(attributes, Name.NAME, sapAttributesLength.get(USERNAME));

        function.getImportParameterList().setValue(USERNAME, userName);
        // Alternative logon name for the user. This can be used in some logon scenarios instead of the SAP user name.
//        function.getImportParameterList().getStructure("ALIAS").setValue("USERALIAS",userName);

        // set custom attributes
        setUserCustomAttributes(attributes, function.getImportParameterList(), false);

        // set other attributes
        setGenericAttributes(attributes, function.getImportParameterList(), false);

        // set table type attributes
        setTableTypeAttributes(attributes, function.getTableParameterList(), function.getImportParameterList(), false);

        // handle password & execute create user
        handlePassword(function, attributes, userName, false, true);

        String savedUserName = function.getImportParameterList().getString(USERNAME);
        LOG.info("Saved UserName: {0}, importParameterList: {1}, importParameterList: {2}", savedUserName, function.getImportParameterList().toXML(), function.getTableParameterList().toXML());

        // assign ACTIVITYGROUPS if needed
        assignActivityGroups(attributes, userName);

        // assign PROFILES if needed
        assignProfiles(attributes, userName);

        // enable/disable/unlock user
        handleActivation(attributes, userName);

        return new Uid(savedUserName);
    }

    private boolean handlePassword(JCoFunction function, Set<Attribute> attributes, String userName, boolean updateUser, boolean updateNeeded) throws JCoException {
        String passwordAttribute = OperationalAttributeInfos.PASSWORD.getName();
        final StringBuilder pwd = new StringBuilder();
        GuardedString password = getAttr(attributes, passwordAttribute, GuardedString.class, null);
        // we need to set password
        if (password != null) {
            // unencrypt password
            password.access(new GuardedString.Accessor() {
                @Override
                public void access(char[] chars) {
                    pwd.append(new String(chars));
                }
            });

            // check password max length
            if (configuration.getFailWhenTruncating() && pwd.toString().length() > sapAttributesLength.get(BAPIPWD)) {
                throw handlePasswordException(new InvalidPasswordException("Attribute " + passwordAttribute + " with value XXXX (secured) is longer then maximum length in SAP " + sapAttributesLength.get(passwordAttribute + ", failWhenTruncating=enabled")));
            }

            // validate password in SAP
            validatePassword(pwd.toString());

            // if we set two times the same password, SAP forbid to set the same password for second time - password policy
            // so we first check if new password is not already set to SAP and if yes, we can ignore password update
            if (updateUser && isPasswordAlreadySet(userName, pwd.toString())) {
                // execute create or update user if needed
                if (updateNeeded) {
                    executeFunction(function);
                }
                // password was NOT updated
                return false;
            }

            // we really need to set new password
            if (!configuration.getChangePasswordAtNextLogon()) {
                // if we need unexpired password, we must first set temp password
                // (I need old password, but old password I don't have, so I change old password to tempPwd)
                String tempPwd = generateTempPassword();
                JCoStructure passwordStructure = function.getImportParameterList().getStructure("PASSWORD");
                passwordStructure.setValue(BAPIPWD, tempPwd.toString());
                if (updateUser) {
                    JCoStructure passwordStructureX = function.getImportParameterList().getStructure("PASSWORDX");
                    passwordStructureX.setValue(BAPIPWD, SELECT);
                }
                // execute create or update user
                executeFunction(function);

                // and in next step, temp password we change to needed password
                JCoFunction changePassFunction = destination.getRepository().getFunction("SUSR_USER_CHANGE_PASSWORD_RFC");
                if (changePassFunction == null)
                    throw new RuntimeException("SUSR_USER_CHANGE_PASSWORD_RFC not found in SAP.");

                changePassFunction.getImportParameterList().setValue("BNAME", userName);
                changePassFunction.getImportParameterList().setValue("PASSWORD", tempPwd);
                changePassFunction.getImportParameterList().setValue("NEW_PASSWORD", pwd.toString());

                try {
                    executeFunction(changePassFunction);
                } catch (JCoException e) {
                    LOG.error("can't change password: " + e, e);
                    if (e.getGroup() == 126 && "193".equalsIgnoreCase(e.getMessageNumber())) {
                        throw handlePasswordException(new PasswordExpiredException("Choose a password that is different from your last & passwords for user " + userName + ": " + e, e));
                    } else if (e.getGroup() == 126 && "190".equalsIgnoreCase(e.getMessageNumber())) {
                        LOG.warn("User " + userName + " is locked after too many failed logins, try to unlocking");
                        // try unlock user
                        JCoFunction functionUnlock = destination.getRepository().getFunction("BAPI_USER_UNLOCK");
                        if (functionUnlock == null)
                            throw new RuntimeException("BAPI_USER_UNLOCK not found in SAP.");

                        functionUnlock.getImportParameterList().setValue(USERNAME, userName);

                        try {
                            executeFunction(functionUnlock);
                            // execute change password again
                            executeFunction(changePassFunction);
                        } catch (JCoException eu) {
                            throw new PermissionDeniedException("Password is not yet changeable remotely, please unlock user " + userName + " manually in GUI: " + e, e);
                        }
                    }
                }
                LOG.ok("User " + userName + " don't need to change his password on next login.");
            } else {
                // set password - need change it at next logon
                JCoStructure passwordStructure = function.getImportParameterList().getStructure("PASSWORD");
                passwordStructure.setValue(BAPIPWD, pwd.toString());
                if (updateUser) {
                    JCoStructure passwordStructureX = function.getImportParameterList().getStructure("PASSWORDX");
                    passwordStructureX.setValue(BAPIPWD, SELECT);
                }
                // execute create or update user
                executeFunction(function);
                LOG.ok("User " + userName + " need to change his password on next login.");
            }

            // hack for Information message: Number of failed password login attempts: 1 (see long text)
            isPasswordAlreadySet(userName, pwd.toString());

            // password was updated;
            return true;
        }
        // we don't need to change password
        else {
            // execute create or update user if needed
            if (updateNeeded) {
                executeFunction(function);
            }
            // password was NOT updated;
            return false;
        }
    }

    private void transactionCommit() throws JCoException {
        JCoFunction function = destination.getRepository().getFunction("BAPI_TRANSACTION_COMMIT");
        if (function == null)
            throw new RuntimeException("BAPI_TRANSACTION_COMMIT not found in SAP.");

        function.getImportParameterList().setValue("WAIT", SELECT);

        executeFunction(function);
    }

    private void transactionRollback() throws JCoException {
        JCoFunction function = destination.getRepository().getFunction("BAPI_TRANSACTION_ROLLBACK");
        if (function == null)
            throw new RuntimeException("BAPI_TRANSACTION_ROLLBACK not found in SAP.");

        executeFunction(function);
    }

    private boolean setUserCustomAttributes(Set<Attribute> attributes, JCoParameterList importParameterList, boolean select) {
        boolean updateNeeded = false;

        Long enableDate = getAttr(attributes, OperationalAttributes.ENABLE_DATE_NAME, Long.class, null);
        Long disableDate = getAttr(attributes, OperationalAttributes.DISABLE_DATE_NAME, Long.class, null);
        if (enableDate != null || disableDate != null) {
            JCoStructure logonStructure = importParameterList.getStructure("LOGONDATA");
            if (enableDate != null) {
                logonStructure.setValue(GLTGV, SAP_DF.format(new Date(enableDate)));
                if (select) {
                    JCoStructure logonStructureX = importParameterList.getStructure("LOGONDATAX");
                    logonStructureX.setValue(GLTGV, SELECT);
                    updateNeeded = true;
                }
            }
            if (disableDate != null) {
                logonStructure.setValue(GLTGB, SAP_DF.format(new Date(disableDate)));
                if (select) {
                    JCoStructure logonStructureX = importParameterList.getStructure("LOGONDATAX");
                    logonStructureX.setValue(GLTGB, SELECT);
                    updateNeeded = true;
                }
            }
        }

        return updateNeeded;
    }

    private boolean setGenericAttributes(Set<Attribute> attributes, JCoParameterList importParameterList, boolean select) throws ClassNotFoundException {
        boolean updateNeeded = false;

        for (Attribute attribute : attributes) {
            String name = attribute.getName();
            if (!name.contains(SEPARATOR) || name.startsWith("__") || !sapAttributesType.containsKey(name)) { // for examle __PASSWORD__, or tables
                //LOG.ok("attribute managed elsewhere: {0}", attribute);
                continue; // not structure attribute, managed manually
            }

            String[] splittedName = name.split("\\" + SEPARATOR);
            String structureName = splittedName[0];
            String structureNameX = splittedName[0] + "X";
            String attributeName = splittedName[1];
            Integer length = sapAttributesLength.get(name);
            String classs = sapAttributesType.get(name);
            Class type = Class.forName(classs);
            Object value = getAttr(attributes, name, type, length);
            //LOG.ok("structureName: {0}, attributeName: {1}, length: {2}, className: {3}, value: {4}", structureName, attributeName, length, classs, value);
            JCoStructure structure = importParameterList.getStructure(structureName);
            structure.setValue(attributeName, value);
            if (select) {
                if ("UCLASSX".equals(structureNameX)) {
                    attributeName = "UCLASS"; // not standard attribute :(
                } else if ("ALIASX".equals(structureNameX)) {
                    attributeName = "BAPIALIAS"; // not standard attribute :(
                }
                LOG.ok("structureNameX: {0}, attributeName: {1}, length: {2}, className: {3}, value: {4}", structureNameX, attributeName, length, classs, SELECT);
                JCoStructure structureX = importParameterList.getStructure(structureNameX);
                if (!contains(CREATE_ONLY_ATTRIBUTES, structureName + SEPARATOR + attributeName)) {
                    structureX.setValue(attributeName, SELECT);
                    updateNeeded = true;
                } else {
                    LOG.warn("Attribute " + attributeName + " in structure " + structureNameX + " is only Creatable (not Updateable), ignoring changing it to " + value);
                }
            }
        }

        return updateNeeded;
    }


    private boolean setTableTypeAttributes(Set<Attribute> attributes, JCoParameterList tableParameterList, JCoParameterList importParameterList, boolean select) throws ClassNotFoundException {
        boolean updateNeeded = false;

        for (Attribute attribute : attributes) {
            String attributeName = attribute.getName();
            boolean notUpdateableTable = true;
            for (String enabledTables : configuration.getTableParameterNames()) {
                // profile and activitygroups are changed over special BAPI methods
                if (attributeName.startsWith(enabledTables) && !attributeName.startsWith(PROFILES) && !attributeName.startsWith(ACTIVITYGROUPS)) {
                    notUpdateableTable = false;
                }
            }
            if (notUpdateableTable) {
                //LOG.ok("not a table attribute : {0}", attribute);
                continue; // not updateable table attribute, managed elsewhere
            }
            // shortlink in Table
            if (attributeName.equals(GROUPS_USERGROUP)) {
                attributeName = GROUPS;
            }

            Table table = null;
            try {
                table = new Table(attributes, attributeName);
            } catch (Exception e) {
                throw new InvalidAttributeValueException("Not parsable " + attributeName + " in attributes " + attributes + ", " + e, e);
            }
            // get table
            JCoTable jCoTable = tableParameterList.getTable(attributeName);
            // put values
            if (table != null && table.size() > 0) {
                //some tables need to set change flag
                JCoStructure structureX = null;
                if (select && TABLES_WITH_CHANGE_FLAG.contains(attributeName)) {
                    String selectAttributeName = attributeName + SELECT;
                    if (attributeName.equals("PARAMETER1")) { // same as PARAMETER
                        selectAttributeName = "PARAMETERX";
                    }
                    structureX = importParameterList.getStructure(selectAttributeName);
                }

                for (Item item : table.getValues()) {
                    jCoTable.appendRow();
                    updateNeeded = true;
                    for (String key : item.getValues().keySet()) {
                        // set values
                        jCoTable.setValue(key, item.getValues().get(key));
                        // set change flags at least one
                        if (structureX != null) {
                            structureX.setValue(key, SELECT);
                        }
                    }
                }
                updateNeeded = true;
            }

            // if we need delete and we need set change fla
            if (table != null && table.isUpdate() && table.size() == 0 && select && TABLES_WITH_CHANGE_FLAG.contains(attributeName)) {
                String selectAttributeName = attributeName + SELECT;
                if (attributeName.equals("PARAMETER1")) { // same as PARAMETER
                    selectAttributeName = "PARAMETERX";
                }

                JCoStructure structureX = importParameterList.getStructure(selectAttributeName);
                JCoFieldIterator fieldIterator = structureX.getFieldIterator();
                while (fieldIterator.hasNextField()) {
                    JCoField field = fieldIterator.nextField();
                    structureX.setValue(field.getName(), SELECT);
                }
                updateNeeded = true;
            }

            // communication data-s has his custom change flag in "ADDCOMX"
            if (table != null && table.isUpdate() && select && COMMUNICATION_DATA_TABLES_WITH_CHANGE_FLAG.contains(attributeName)) {
                // attribute ADDTEL in ADDCOMX is as ADTEL (only single D)
                String shortFieldName = attributeName.replaceFirst("ADD", "AD");
                importParameterList.getStructure("ADDCOMX").setValue(shortFieldName, SELECT);
                updateNeeded = true;
            }
        }

        return updateNeeded;
    }

    private boolean contains(String[] datas, String value) {
        for (String data : datas) {
            if (data.equalsIgnoreCase(value)) {
                return true;
            }
        }

        return false;
    }

    private String getStringAttr(Set<Attribute> attributes, String attrName, Integer length) throws InvalidAttributeValueException {
        return getAttr(attributes, attrName, String.class, length);
    }

    private <T> T getAttr(Set<Attribute> attributes, String attrName, Class<T> type, Integer length) throws InvalidAttributeValueException {
        return getAttr(attributes, attrName, type, null, length);
    }

    public <T> T getAttr(Set<Attribute> attributes, String attrName, Class<T> type, T defaultVal, Integer length) throws InvalidAttributeValueException {
        for (Attribute attr : attributes) {
            if (attrName.equals(attr.getName())) {
                List<Object> vals = attr.getValue();
                if (vals == null || vals.isEmpty()) {
                    // set empty value
                    return null;
                }
                if (vals.size() == 1) {
                    Object val = vals.get(0);
                    if (val == null) {
                        // set empty value
                        return null;
                    } else if (type.isAssignableFrom(val.getClass())) {
                        return checkLength((T) val, length, attrName);
                    }
                    throw new InvalidAttributeValueException("Unsupported type " + val.getClass() + " for attribute " + attrName);
                }
                throw new InvalidAttributeValueException("More than one value for attribute " + attrName);
            }
        }
        // set default value when attrName not in changed attributes
        return defaultVal;
    }

    private <T> T checkLength(T val, Integer length, String attrName) {
        if (val == null || length == null) {
            return val;
        } else if (val instanceof String) {
            String stringVal = (String) val;
            if (configuration.getFailWhenTruncating() && stringVal.length() > length) {
                throw new InvalidAttributeValueException("Attribute " + attrName + " with value " + val + " is longer then maximal length in SAP " + length + ", failWhenTruncating=enabled");
            }
        } else {
            LOG.warn("TODO: implement truncation check for type: " + val.getClass() + ", val: " + val + ", length: " + length + ", attribute: " + attrName);
        }

        return val;
    }


    @Override
    public void delete(ObjectClass objectClass, Uid uid, OperationOptions operationOptions) {
        if (objectClass.is(ObjectClass.ACCOUNT_NAME)) {
            try {
                LOG.info("delete user, Uid: {0}", uid);

                JCoFunction function = destination.getRepository().getFunction("BAPI_USER_DELETE");
                function.getImportParameterList().setValue(USERNAME, uid.getUidValue());
                executeFunction(function);

            } catch (JCoException e) {
                throw new ConnectorIOException(e.getMessage(), e);
            }
        } else {
            throw new UnsupportedOperationException("Unsupported object class " + objectClass);
        }
    }

    @Override
    public Uid update(ObjectClass objectClass, Uid uid, Set<Attribute> attributes, OperationOptions operationOptions) {
        if (objectClass.is(ObjectClass.ACCOUNT_NAME)) {
            boolean needRollback = false;
            try {
                if (configuration.getUseTransaction()) {
                    JCoContext.begin(destination);
                }

                Uid retUid = updateUser(uid, attributes);

                if (configuration.getUseTransaction()) {
                    transactionCommit();
                }

                return retUid;

            } catch (ConnectorException ce) {
                if (configuration.getUseTransaction()) {
                    needRollback = true;
                }
                throw ce; // handled in framework
            } catch (Exception e) {
                if (configuration.getUseTransaction()) {
                    needRollback = true;
                }
                // need to recreate
                throw new ConnectorIOException(e.getMessage(), e);
            } finally {
                if (configuration.getUseTransaction()) {
                    try {
                        if (needRollback) {
                            transactionRollback();
                        }
                    } catch (JCoException e) {
                        LOG.warn(e, e.toString());
                    }
                    try {
                        JCoContext.end(destination);
                    } catch (JCoException e) {
                        LOG.warn(e, e.toString());
                    }
                }
            }
        } else {
            throw new UnsupportedOperationException("Unsupported object class " + objectClass);
        }
    }

    private Uid updateUser(Uid uid, Set<Attribute> attributes)
            throws JCoException, ClassNotFoundException, TransformerException {
        LOG.info("updateUser {0} attributes: {1}", uid, attributes);

        JCoFunction function = destination.getRepository().getFunction("BAPI_USER_CHANGE");
        if (function == null)
            throw new RuntimeException("BAPI_USER_CHANGE not found in SAP.");

        String userName = uid.getUidValue();

        String newUserName = getStringAttr(attributes, Name.NAME, sapAttributesLength.get(USERNAME));

        if (!StringUtil.isEmpty(newUserName) && !userName.equalsIgnoreCase(newUserName)) {
            throw new PermissionDeniedException("SAP don't support RENAME user from '" + userName + "' to '" + newUserName + "'");
        }

        function.getImportParameterList().setValue(USERNAME, userName);
        // Alternative logon name for the user. This can be used in some logon scenarios instead of the SAP user name.
//        function.getImportParameterList().getStructure("ALIAS").setValue("USERALIAS",userName);

        // set custom attributes
        boolean updateNeededCustom = setUserCustomAttributes(attributes, function.getImportParameterList(), true);

        // set other attributes
        boolean updateNeededGeneric = setGenericAttributes(attributes, function.getImportParameterList(), true);

        // set table type attributes
        boolean updateNeededTable = setTableTypeAttributes(attributes, function.getTableParameterList(), function.getImportParameterList(), true);

        // handle password & execute update user if needed
        boolean updateNeededPassword = handlePassword(function, attributes, userName, true, updateNeededCustom || updateNeededGeneric || updateNeededTable);

        String changedUserName = function.getImportParameterList().getString(USERNAME);
        LOG.info("Changed? {0}, UserName: {1}, importParameterList: {2}, tableParameterList: {3}", (updateNeededCustom || updateNeededGeneric || updateNeededTable || updateNeededPassword), changedUserName, function.getImportParameterList().toXML(), function.getTableParameterList().toXML());

        // assign ACTIVITYGROUPS if needed
        assignActivityGroups(attributes, userName);

        // assign PROFILES if needed
        assignProfiles(attributes, userName);

        // enable/disable/unlock user
        handleActivation(attributes, userName);

        return new Uid(changedUserName);
    }

    private void handleActivation(Set<Attribute> attributes, String userName) throws JCoException {
        Boolean lockOut = getAttr(attributes, OperationalAttributes.LOCK_OUT_NAME, Boolean.class, null);
        Boolean enable = getAttr(attributes, OperationalAttributes.ENABLE_NAME, Boolean.class, null);
        if (lockOut != null) {
            // locking is not supported
            if (lockOut) {
                throw new PermissionDeniedException("LOCK_OUT is " + lockOut + ", supported is only unlock operation (false)");
            }
            // unlocking is supported
            // unlock account after logon locked by incorrect logon attempts
            if (enable != null && enable) {
                // user is unlocked when we run BAPI_USER_UNLOCK to enable it later
                LOG.ok("lockoutStatus is set to: " + lockOut + ", enable: " + enable + ", unlocking account over enable operation");
            } else if (enable != null && !enable) {
                // user will be disabled, but we need to unlock also, we enable it now, and later disable it
                LOG.ok("lockoutStatus is set to: " + lockOut + ", enable: " + enable + ", enabling user to unlock his account and disable it");
                enableOrDisableUser(true, userName);
            } else if (enable == null) {
                // we need to read administrative status, enable account to unlock it and if old status was disabled, disable it
                JCoFunction function = destination.getRepository().getFunction("BAPI_USER_GET_DETAIL");
                function.getImportParameterList().setValue(USERNAME, userName);
                executeFunction(function);

                boolean considerGlobalLock = configuration.getConsiderGlobalLock();
                JCoStructure islocked = function.getExportParameterList().getStructure("ISLOCKED");
                Boolean enabledBefore = isAccountEnabled(islocked, considerGlobalLock);

                LOG.ok("lockoutStatus is set to: " + lockOut + ", enable: " + enable + ", readed administrative status from SAP: " + enabledBefore + ", unlocking acount and setting the same result");
                enableOrDisableUser(true, userName);

                if (!enabledBefore) {
                    enableOrDisableUser(false, userName);
                }
            }
        }

        if (enable != null) {
            enableOrDisableUser(enable, userName);
        }
    }

    private void enableOrDisableUser(boolean enable, String userName) throws JCoException {
        String functionName = enable ? "BAPI_USER_UNLOCK" : "BAPI_USER_LOCK";
        JCoFunction functionLock = destination.getRepository().getFunction(functionName);
        if (functionLock == null)
            throw new RuntimeException(functionName + " not found in SAP.");

        functionLock.getImportParameterList().setValue(USERNAME, userName);
        executeFunction(functionLock);
    }

    private void assignActivityGroups(Set<Attribute> attributes, String userName)
            throws JCoException, TransformerException {

        Table activityGroups = null;
        try {
            activityGroups = new Table(attributes, ACTIVITYGROUPS);
        } catch (Exception e) {
            throw new InvalidAttributeValueException("Not parsable ACTIVITYGROUPS in attributes " + attributes + ", " + e, e);
        }

        if (!activityGroups.isUpdate()) {
            return;
        }

        //load current activitygroups from sap to avoid resetting roles if merge config is enabled
        Optional<Table> tableOldActivitygroups = Optional.empty();
        if(configuration.getMergeAgrNameWithExistingAcitivitygroupsValue() == Boolean.TRUE){
            JCoFunction functionDetail = destination.getRepository().getFunction("BAPI_USER_GET_DETAIL");
            if (functionDetail == null)
                throw new RuntimeException("BAPI_USER_GET_DETAIL not found in SAP.");

            functionDetail.getImportParameterList().setValue(USERNAME, userName);
            executeFunction(functionDetail);
            tableOldActivitygroups = Optional.of(new Table(functionDetail.getTableParameterList().getTable(ACTIVITYGROUPS)));
        }

        JCoFunction functionAssign = destination.getRepository().getFunction("BAPI_USER_ACTGROUPS_ASSIGN");
        if (functionAssign == null)
            throw new RuntimeException("BAPI_USER_ACTGROUPS_ASSIGN not found in SAP.");

        functionAssign.getImportParameterList().setValue(USERNAME, userName);
        JCoTable activityGroupsTable = functionAssign.getTableParameterList().getTable(ACTIVITYGROUPS);

        if (activityGroups.size() > 0) {
            for (Item newItem : activityGroups.getValues()) {
                Optional<Item> matchingOldValue = tableOldActivitygroups.map(Table::getValues)
                                                                        .orElse(Collections.emptyList())
                                                                        .stream()
                                                                        .filter(item -> Objects.equals(
                                                                                newItem.getByAttribute(AGR_NAME),
                                                                                item.getByAttribute(AGR_NAME)))
                                                                        .findFirst();
                activityGroupsTable.appendRow();
                activityGroupsTable.setValue(AGR_NAME, newItem.getByAttribute(AGR_NAME));
                String fromDat = applyDeltaToItemAttribute(newItem, matchingOldValue, "FROM_DAT");
                if (fromDat != null) {
                    activityGroupsTable.setValue("FROM_DAT", fromDat);
                }
                String toDat = applyDeltaToItemAttribute(newItem, matchingOldValue,"TO_DAT");
                if (toDat != null) {
                    activityGroupsTable.setValue("TO_DAT", toDat);
                }
                String argText = applyDeltaToItemAttribute(newItem, matchingOldValue,"AGR_TEXT");
                if (argText != null) {
                    activityGroupsTable.setValue("AGR_TEXT", argText);
                }
                String orgFlag = applyDeltaToItemAttribute(newItem, matchingOldValue,"ORG_FLAG");
                if (orgFlag != null) {
                    activityGroupsTable.setValue("ORG_FLAG", orgFlag);
                }
            }
        }

        executeFunction(functionAssign);
        LOG.info("ACTGROUPS_ASSIGN modify {0}, TPL: {1}", activityGroups.isUpdate(), functionAssign.getTableParameterList().toXML());
    }
    private String applyDeltaToItemAttribute(Item newItem,Optional<Item> oldItem, String attributeName){
        //if the item is an xml string it can provide all the values
        //if not we need to rely on the old value to avoid an overwrite of the old values.
        if(newItem.isXml()){
            return newItem.getByAttribute(attributeName);
        } else {
            return oldItem.map(item -> item.getByAttribute(attributeName)).orElse(null);
        }
    }

    private void assignProfiles(Set<Attribute> attributes, String userName) throws JCoException {
        Table profiles = null;
        try {
            profiles = new Table(attributes, PROFILES);
        } catch (Exception e) {
            throw new InvalidAttributeValueException("Not parsable PROFILES in attributes " + attributes + ", " + e, e);
        }
        JCoFunction functionAssign = destination.getRepository().getFunction("BAPI_USER_PROFILES_ASSIGN");
        if (functionAssign == null)
            throw new RuntimeException("BAPI_USER_PROFILES_ASSIGN not found in SAP.");

        functionAssign.getImportParameterList().setValue(USERNAME, userName);
        JCoTable profilesTable = functionAssign.getTableParameterList().getTable(PROFILES);

        if (profiles != null && profiles.size() > 0) {
            for (Item ag : profiles.getValues()) {
                profilesTable.appendRow();
                profilesTable.setValue(BAPIPROF, ag.getByAttribute(BAPIPROF));
                String bapipText = ag.getByAttribute("BAPIPTEXT");
                if (bapipText != null) {
                    profilesTable.setValue("BAPIPTEXT", bapipText);
                }
                String bapiType = ag.getByAttribute("BAPITYPE");
                if (bapiType != null) {
                    profilesTable.setValue("BAPITYPE", bapiType);
                }
                String bapiAktps = ag.getByAttribute("BAPIAKTPS");
                if (bapiAktps != null) {
                    profilesTable.setValue("BAPIAKTPS", bapiAktps);
                }
            }
        }

        if (profiles.isUpdate()) {
            executeFunction(functionAssign);
        }
        LOG.info("PROFILES_ASSIGN modify {0}, TPL: {1}", profiles.isUpdate(), functionAssign.getTableParameterList().toXML());
    }

    @Override
    public void sync(ObjectClass objectClass, SyncToken syncToken, SyncResultsHandler syncResultsHandler, OperationOptions operationOptions) {
        if (objectClass.is(ObjectClass.ACCOUNT_NAME)) {    // __ACCOUNT__
            try {
                syncUser(syncToken, syncResultsHandler, operationOptions);
            } catch (Exception e) {
                throw new ConnectorIOException(e.getMessage(), e);
            }
        } else {
            throw new UnsupportedOperationException("Unsupported object class " + objectClass);
        }
    }

    private void syncUser(SyncToken token, SyncResultsHandler handler, OperationOptions options) throws JCoException, ParseException, TransformerException, ParserConfigurationException {
        LOG.info("syncUser, token: {0}, options: {1}", token, options);
        Date fromToken = null;
        if (token != null) {
            Object fromTokenValue = token.getValue();
            if (fromTokenValue instanceof Long) {
                fromToken = new Date((Long) fromTokenValue);
            } else {
                LOG.warn("Synchronization token is not long, ignoring");
            }
        }

        JCoFunction function = destination.getRepository().getFunction("BAPI_USER_GETLIST");
        if (function == null)
            throw new RuntimeException("BAPI_USER_GETLIST not found in SAP.");

        // Use SELECTION_RANGE (ranges semantics: rows on different fields are AND-combined) so we can add a
        // MODTIME bound without the LOGOP machinery that SELECTION_EXP requires for multiple rows.
        JCoTable range = function.getTableParameterList().getTable("SELECTION_RANGE");
        range.appendRow();
        range.setValue("PARAMETER", "LASTMODIFIED");
        range.setValue("FIELD", "MODDATE");
        range.setValue("SIGN", "I");
        range.setValue("OPTION", "GE");
        range.setValue("LOW", SAP_DATS.format(fromToken)); // internal DATS format yyyyMMdd

        // Narrow server-side by time as well, but only when the token date is the current SAP server day:
        // MODDATE and MODTIME cannot be OR-combined, and a MODTIME floor applied across multiple days would
        // wrongly drop users changed on a later day at an earlier time of day. The per-user
        // lastModification.after(fromToken) check below remains the exact filter.
        Date serverNow = getServerTime();
        if (serverNow != null && SAP_DATS.format(fromToken).equals(SAP_DATS.format(serverNow))) {
            range.appendRow();
            range.setValue("PARAMETER", "LASTMODIFIED");
            range.setValue("FIELD", "MODTIME");
            range.setValue("SIGN", "I");
            range.setValue("OPTION", "GE");
            range.setValue("LOW", SAP_TIMS.format(fromToken)); // internal TIMS format HHmmss
        }

        executeFunction(function);

        JCoTable userList = function.getTableParameterList().getTable("USERLIST");
        LOG.info("Number of users to read details: " + userList.getNumRows());
        int count = 0;
        int changed = 0;
        if (userList.getNumRows() > 0) {
            do {
                if (++count % 10 == 0) {
                    LOG.ok("syncAccount: processing {0}. of {1} users, changed: {2}", count, userList.getNumRows(), changed);
                }
                String userName = userList.getString(USERNAME);
                JCoFunction functionDetail = destination.getRepository().getFunction("BAPI_USER_GET_DETAIL");
                functionDetail.getImportParameterList().setValue(USERNAME, userName);

                executeFunction(functionDetail);

                JCoStructure lastmodifiedStructure = functionDetail.getExportParameterList().getStructure("LASTMODIFIED");
                String modDate = lastmodifiedStructure.getString("MODDATE");
                String modTime = lastmodifiedStructure.getString("MODTIME");
                // check not only date in filter, but also time and procee only changed after MODDATE and MODTIME
                Date lastModification = DATE_TIME.parse(modDate + " " + modTime);
                if (lastModification.after(fromToken)) {
                    changed++;

                    JCoFunction userLoginInfoFunc = runUserLoginInfoFunction(userName);

                    ConnectorObject connectorObject = convertUserToConnectorObject(functionDetail, userLoginInfoFunc);

                    SyncDeltaBuilder deltaBuilder = new SyncDeltaBuilder();
                    SyncToken deltaToken = new SyncToken(lastModification.getTime());
                    deltaBuilder.setToken(deltaToken);

                    // all users are updated or created, we can differentiate create from update over
                    // user.getCreateDate().after(fromToken), but it's not necessary to do this
                    SyncDeltaType deltaType = SyncDeltaType.CREATE_OR_UPDATE;

                    deltaBuilder.setObject(connectorObject);
                    deltaBuilder.setUid(new Uid(userName));

                    deltaBuilder.setDeltaType(deltaType);

                    handler.handle(deltaBuilder.build());
                }
            } while (userList.nextRow());
        }

        LOG.info("{0} user(s) changed in SAP from date {1}", changed, fromToken);
    }

    @Override
    public SyncToken getLatestSyncToken(ObjectClass objectClass) {
        if (objectClass.is(ObjectClass.ACCOUNT_NAME)) {    // __ACCOUNT__

            // Use the SAP server time as the high-water mark so it is directly comparable with the users'
            // server-side MODDATE/MODTIME (no client/server clock or timezone skew). Fall back to the local
            // clock only when GET_SYSTEM_TIME_REMOTE is unavailable.
            Date now = getServerTime();
            if (now == null) {
                LOG.warn("GET_SYSTEM_TIME_REMOTE not available, falling back to local time for SyncToken");
                Calendar local = new GregorianCalendar();
                local.set(Calendar.MILLISECOND, 0); // we don't have milisecond precision from SAP in LASTMODIFIED
                now = local.getTime();
            }
            // Take the high-water mark one second BEFORE the server time. MODTIME has only second
            // precision and the change comparison is strict (lastModification.after(token)), so a change
            // happening in the same second as this token would otherwise be missed on the next poll. The
            // one-second overlap only causes a few changes to be re-read, which is harmless (sync is idempotent).
            long tokenMillis = now.getTime() - 1000L;
            SyncToken syncToken = new SyncToken(tokenMillis);
            LOG.info("returning SyncToken: {0} ({1}, server time {2})", syncToken, new Date(tokenMillis), now);
            return syncToken;

        } else {
            throw new UnsupportedOperationException("Unsupported object class " + objectClass);
        }
    }

    /**
     * Current SAP server date/time via GET_SYSTEM_TIME_REMOTE, parsed with the same formatter used for the
     * users' MODDATE/MODTIME so the values are directly comparable. Returns null (so callers can fall back
     * to the local clock) when the function module is unavailable or not authorized.
     */
    private Date getServerTime() {
        try {
            JCoFunction function = destination.getRepository().getFunction("GET_SYSTEM_TIME_REMOTE");
            if (function == null) {
                return null;
            }
            function.execute(destination);
            JCoParameterList exports = function.getExportParameterList();
            String date = exports.getString("L_DATE"); // yyyy-MM-dd
            String time = exports.getString("L_TIME"); // HH:mm:ss
            return DATE_TIME.parse(date + " " + time);
        } catch (Exception e) {
            LOG.warn("Could not read SAP server time (GET_SYSTEM_TIME_REMOTE): {0}", e);
            return null;
        }
    }

    @Override
    public Object runScriptOnConnector(ScriptContext scriptContext, OperationOptions operationOptions) {
        String command = scriptContext.getScriptText();
        String[] commandList = command.split("\\s+");
        ProcessBuilder pb = new ProcessBuilder(commandList);
        Map<String, String> env = pb.environment();
        for (Map.Entry<String, Object> argEntry : scriptContext.getScriptArguments().entrySet()) {
            String varName = argEntry.getKey();
            Object varValue = argEntry.getValue();
            if (varValue == null) {
                env.remove(varName);
            } else {
                env.put(varName, varValue.toString());
            }
        }
        Process process;
        try {
            LOG.info("Executing ''{0}''", command);
            process = pb.start();
        } catch (IOException e) {
            LOG.error("Execution of ''{0}'' failed (exec): {1} ({2})", command, e.getMessage(), e.getClass());
            throw new ConnectorIOException(e.getMessage(), e);
        }
        try {
            int exitCode = process.waitFor();
            LOG.info("Execution of ''{0}'' finished, exit code {1}", command, exitCode);
            return exitCode;
        } catch (InterruptedException e) {
            LOG.error("Execution of ''{0}'' failed (waitFor): {1} ({2})", command, e.getMessage(), e.getClass());
            throw new ConnectionBrokenException(e.getMessage(), e);
        }
    }

    private String generateTempPassword() {
        JCoFunction function = null;
        try {
            function = destination.getRepository().getFunction("SUSR_GENERATE_PASSWORD");
            executeFunction(function);
            String pwd = function.getExportParameterList().getString("PASSWORD");
            return pwd;
        } catch (Exception e) {
            LOG.warn("Using hardcoded temp password: " + e);
            return "S&r7tP(%s";
        }
    }

    private boolean isPasswordAlreadySet(String userName, String password) throws JCoException {
        JCoFunction function = destination.getRepository().getFunction("SUSR_LOGIN_CHECK_RFC");
        if (function == null)
            throw new RuntimeException("SUSR_LOGIN_CHECK_RFC not found in SAP.");
        function.getImportParameterList().setValue("BNAME", userName);
        function.getImportParameterList().setValue("PASSWORD", password);

        try {
            function.execute(destination);
        } catch (JCoException e) {
            if (e.getGroup() == 126 && "152".equalsIgnoreCase(e.getMessageNumber())) {
                // (126) WRONG_PASSWORD: WRONG_PASSWORD Message 152 of class 00 type E
                return false;
            } else if ((e.getGroup() == 126 && "200".equalsIgnoreCase(e.getMessageNumber())) || e.toString().contains("NO_CHECK_FOR_THIS_USER")) {
                LOG.error("Password logon no longer possible - too many failed attempts: " + e, e);
                return false;
            } else if ((e.getGroup() == 148 && "148".equalsIgnoreCase(e.getMessageNumber())) || e.toString().contains("USER_NOT_ACTIVE")) {
                LOG.warn("User is not active now, but password is correct: " + e, e);
                return true;
            } else if ((e.getGroup() == 126 && "158".equalsIgnoreCase(e.getMessageNumber())) || e.toString().contains("USER_LOCKED")) {
                //(126) USER_LOCKED: USER_LOCKED Message 158 of class 00 type E
                LOG.warn("User is locked, but password is correct: " + e, e);
                return true;
            } else if ((e.getGroup() == 126 && "012".equalsIgnoreCase(e.getMessageNumber())) || e.toString().contains("PASSWORD_EXPIRED")) {
                //(126) PASSWORD_EXPIRED: PASSWORD_EXPIRED Message 012 of class 00 type E
                LOG.warn("Password is expired: " + e, e);
                return true;
            } else {
                LOG.error(e, e.toString());
                throw e;
            }
        }

        return true;

    }

    private void validatePassword(String password) throws JCoException {
        JCoFunction function = destination.getRepository().getFunction("PASSWORD_FORMAL_CHECK");
        if (function == null)
            throw new RuntimeException("PASSWORD_FORMAL_CHECK not found in SAP.");

        function.getImportParameterList().getStructure("PASSWORD").setValue(BAPIPWD, password);

        try {
            function.execute(destination);
        } catch (JCoException e) {
            if (e.getGroup() != 104) {
                if (e.getGroup() != 123) {
                    throw handlePasswordException(new InvalidPasswordException("Password is too simple"));
                }

                LOG.ok("PASSWORD_FORMAL_CHECK is NOT installed");
            }

            LOG.ok("PASSWORD_FORMAL_CHECK is NOT remote enabled");
        }
    }

    private ConnectorException handlePasswordException(InvalidCredentialException e) {
        if (this.configuration.getPwdChangeErrorIsFatal())
            return e;
        else
            return new InvalidAttributeValueException(e); // wrap exception into soft schema exception
    }

}
