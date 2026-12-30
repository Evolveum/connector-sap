/*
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

import org.testng.annotations.Test;

import java.util.Map;
import java.util.Set;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

/**
 * Unit tests for the sub-table parser, focused on the RFC_READ_TABLE path: an existing
 * RFC_GET_TABLE_ENTRIES sub-table definition stays usable (the fixed-width {@code :<size>} is ignored),
 * a simplified definition without sizes parses the same, and an optional trailing WHERE is supported.
 */
public class SapSubTableParsingTest {

    private TableColumnDefinition column(SubTableMetadata m, String name) {
        return m.getColumns().stream()
                .filter(c -> name.equals(c.getColumnName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no column " + name + " in " + m.getColumns()));
    }

    @Test
    public void legacyDefinitionStillParsesInReadTableMode() {
        SubTableMetadata m = SubTableMetadata.parseConfig(
                "AGR_TEXTS for ACTIVITYGROUP format TSV as ShortDescription="
                        + "MANDT:3:IGNORE,AGR_NAME:30:MATCH,SPRAS:1(\"E\"):IGNORE,LINE:5(\"00000\"):IGNORE,TEXT:80",
                true);

        assertEquals(m.getTableName(), "AGR_TEXTS");
        assertEquals(m.getRootAlias(), "ACTIVITYGROUP", "the 'for' part is the root object class (alias)");
        assertEquals(m.getFormat(), SubTableMetadata.Format.TSV);
        assertEquals(m.getVirtualColumnName(), "ShortDescription");
        assertNull(m.getWhere());

        assertEquals(column(m, "MANDT").getMode(), TableColumnDefinition.Mode.IGNORE);
        assertEquals(column(m, "AGR_NAME").getMode(), TableColumnDefinition.Mode.MATCH);
        assertEquals(column(m, "SPRAS").getMode(), TableColumnDefinition.Mode.IGNORE);
        assertEquals(column(m, "SPRAS").getFilterConstant(), "E");
        assertEquals(column(m, "LINE").getFilterConstant(), "00000");
        assertEquals(column(m, "TEXT").getMode(), TableColumnDefinition.Mode.OUTPUT);
    }

    @Test
    public void simplifiedDefinitionWithoutSizesParsesTheSame() {
        SubTableMetadata m = SubTableMetadata.parseConfig(
                "AGR_TEXTS for ACTIVITYGROUP format TSV as ShortDescription="
                        + "AGR_NAME:MATCH,SPRAS(\"E\"):IGNORE,LINE(\"00000\"):IGNORE,TEXT",
                true);

        assertEquals(column(m, "AGR_NAME").getMode(), TableColumnDefinition.Mode.MATCH);
        assertEquals(column(m, "SPRAS").getFilterConstant(), "E");
        assertEquals(column(m, "SPRAS").getMode(), TableColumnDefinition.Mode.IGNORE);
        assertEquals(column(m, "LINE").getFilterConstant(), "00000");
        assertEquals(column(m, "TEXT").getMode(), TableColumnDefinition.Mode.OUTPUT);
        assertNull(m.getWhere());
    }

    @Test
    public void trailingWhereIsSplitOff() {
        SubTableMetadata m = SubTableMetadata.parseConfig(
                "AGR_TEXTS for ACTIVITYGROUP as Descr=AGR_NAME:MATCH,TEXT WHERE SPRAS = 'E' AND LINE = '00000'",
                true);

        assertEquals(m.getWhere(), "SPRAS = 'E' AND LINE = '00000'");
        assertEquals(m.getFormat(), SubTableMetadata.Format.XML, "format defaults to XML");
        assertEquals(m.getVirtualColumnName(), "Descr");
        assertEquals(column(m, "AGR_NAME").getMode(), TableColumnDefinition.Mode.MATCH);
        assertEquals(column(m, "TEXT").getMode(), TableColumnDefinition.Mode.OUTPUT);
        // the '=' inside the WHERE must not have split the definition
        assertEquals(m.getColumns().size(), 2);
    }

    @Test
    public void whereCanReferenceRootFieldsForTheJoin() {
        SubTableMetadata m = SubTableMetadata.parseConfig(
                "AGR_TEXTS for ACTIVITYGROUP as Descr=TEXT WHERE AGR_NAME = ACTIVITYGROUP.AGR_NAME AND SPRAS = 'D'",
                true);
        assertEquals(m.getRootFieldReferences(), Set.of("AGR_NAME"));
        assertEquals(m.resolveWhere(Map.of("AGR_NAME", "SAP_AUDITOR")), "AGR_NAME = 'SAP_AUDITOR' AND SPRAS = 'D'");
    }

    @Test
    public void whereCanJoinDifferentlyNamedFields() {
        // root HRP1000 as ORGUNITS; join the differently-named OBJID (sub) to PERNR (root)
        SubTableMetadata m = SubTableMetadata.parseConfig(
                "HRP1001 for ORGUNITS as Roles=STEXT WHERE OBJID = ORGUNITS.PERNR", true);
        assertEquals(m.getRootAlias(), "ORGUNITS");
        assertEquals(m.getRootFieldReferences(), Set.of("PERNR"));
        assertEquals(m.resolveWhere(Map.of("PERNR", "00012345")), "OBJID = '00012345'");
    }

    @Test
    public void rootReferenceValueIsQuotedAndEscaped() {
        SubTableMetadata m = SubTableMetadata.parseConfig("T for ROOT as X=F WHERE A = ROOT.B", true);
        assertEquals(m.resolveWhere(Map.of("B", "O'Brien")), "A = 'O''Brien'");
    }

    @Test
    public void noRootReferenceLeavesWhereUnchanged() {
        SubTableMetadata m = SubTableMetadata.parseConfig("T for ROOT as X=F:MATCH,G WHERE SPRAS = 'E'", true);
        assertEquals(m.getRootFieldReferences(), Set.of());
        assertEquals(m.resolveWhere(Map.of()), "SPRAS = 'E'");
    }

    @Test
    public void legacyModeKeepsFixedWidthLengths() {
        SubTableMetadata m = SubTableMetadata.parseConfig(
                "AGR_TEXTS for ACTIVITYGROUP as Descr=MANDT:3:IGNORE,AGR_NAME:30:MATCH,TEXT:80",
                false);
        // offsets are computed from the lengths in legacy mode (TEXT starts after MANDT(3)+AGR_NAME(30))
        assertEquals(column(m, "TEXT").getOffset(), 33);
        assertEquals(column(m, "TEXT").getLength(), 80);
        assertNull(m.getWhere(), "no WHERE handling in legacy mode");
    }
}
