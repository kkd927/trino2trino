/*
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
package io.trino.plugin.trino;

import org.junit.jupiter.api.Test;

import static io.trino.plugin.trino.TrinoConnectionUrl.getConnectionProperties;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class TestTrinoConnectionUrl
{
    private static final String URL = "jdbc:trino://localhost:8080/memory";

    @Test
    void testSourceConnectionProperty()
    {
        assertThat(getConnectionProperties(URL)).containsEntry("source", "trino-trino");
        assertThat(getConnectionProperties(URL + "?clientInfo=source=other")).containsEntry("source", "trino-trino");
        assertThat(getConnectionProperties(URL + "?source=my-app&clientTags=batch")).doesNotContainKey("source");
        assertThat(getConnectionProperties(URL + "?clientTags=batch&s%6Furce=my-app")).doesNotContainKey("source");
        assertThat(getConnectionProperties(URL + "?clientTags=batch&applicationName%50refix=batch-")).doesNotContainKey("source");
    }

    @Test
    void testCatalogPath()
    {
        assertThat(getConnectionProperties(URL + "/")).isEqualTo(getConnectionProperties(URL));
        assertThat(getConnectionProperties(URL + "/default/")).isEqualTo(getConnectionProperties(URL + "/default"));

        assertThatIllegalArgumentException().isThrownBy(() -> getConnectionProperties("jdbc:trino:///memory"))
                .withMessageContaining("remote host");
        assertThatIllegalArgumentException().isThrownBy(() -> getConnectionProperties("jdbc:trino://localhost:8080//default"))
                .withMessageContaining("remote catalog");
        assertThatIllegalArgumentException().isThrownBy(() -> getConnectionProperties(URL + "//"))
                .withMessageContaining("remote catalog");
        assertThatIllegalArgumentException().isThrownBy(() -> getConnectionProperties(URL + "/default/extra"))
                .withMessageContaining("remote catalog");
    }
}
