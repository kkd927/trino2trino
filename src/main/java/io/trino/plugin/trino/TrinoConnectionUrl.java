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

import java.net.URI;
import java.util.Arrays;
import java.util.Properties;
import java.util.regex.Pattern;

import static java.util.Objects.requireNonNullElse;

final class TrinoConnectionUrl
{
    private static final String JDBC_PREFIX = "jdbc:trino://";
    private static final Pattern CATALOG_PATH = Pattern.compile("/[^/]+(?:/[^/]+)?/?");

    private TrinoConnectionUrl() {}

    static Properties getConnectionProperties(String connectionUrl)
    {
        if (connectionUrl == null || !connectionUrl.startsWith(JDBC_PREFIX)) {
            throw new IllegalArgumentException("connection-url must be a Trino JDBC URL with a remote catalog: jdbc:trino://host:port/catalog[/schema]");
        }
        URI uri = URI.create(connectionUrl.substring("jdbc:".length()));
        if (uri.getHost() == null) {
            throw new IllegalArgumentException("connection-url must include a remote host");
        }
        if (!CATALOG_PATH.matcher(uri.getPath()).matches()) {
            throw new IllegalArgumentException("connection-url must include a remote catalog and optional schema: jdbc:trino://host:port/catalog[/schema]");
        }

        Properties properties = new Properties();
        // The JDBC driver splits the decoded query and rejects properties supplied both ways.
        if (Arrays.stream(requireNonNullElse(uri.getQuery(), "").split("&"))
                .noneMatch(parameter -> parameter.startsWith("source=") || parameter.startsWith("applicationNamePrefix="))) {
            properties.setProperty("source", "trino-trino");
        }
        return properties;
    }
}
