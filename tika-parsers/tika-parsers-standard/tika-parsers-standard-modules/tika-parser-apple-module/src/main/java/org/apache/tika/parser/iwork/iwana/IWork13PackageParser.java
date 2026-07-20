/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.tika.parser.iwork.iwana;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import com.dd.plist.NSArray;
import com.dd.plist.NSDictionary;
import com.dd.plist.NSObject;
import com.dd.plist.PropertyListParser;
import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.apache.commons.compress.archivers.zip.ZipFile;
import org.apache.commons.io.IOUtils;
import org.xerial.snappy.Snappy;
import org.xml.sax.ContentHandler;
import org.xml.sax.SAXException;

import org.apache.tika.annotation.TikaComponent;
import org.apache.tika.exception.TikaException;
import org.apache.tika.extractor.EmbeddedDocumentExtractor;
import org.apache.tika.extractor.EmbeddedDocumentUtil;
import org.apache.tika.io.BoundedInputStream;
import org.apache.tika.io.TemporaryResources;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.Property;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.mime.MediaType;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.Parser;
import org.apache.tika.sax.XHTMLContentHandler;

@TikaComponent
public class IWork13PackageParser implements Parser {

    /**
     * All iWork 13 files contain this, so we can detect based on it
     */
    public final static String IWORK13_COMMON_ENTRY = "Metadata/BuildVersionHistory.plist";
    public final static String IWORK13_MAIN_ENTRY = "Index/Document.iwa";

    public static final String IWORKS_PREFIX = "iworks:";
    public static final Property IWORKS_DOC_ID =
            Property.externalText(IWORKS_PREFIX + "document-id");
    public static final Property IWORKS_BUILD_VERSION_HISTORY =
            Property.externalTextBag(IWORKS_PREFIX + "build-version-history");


    private final static Set<MediaType> supportedTypes = Collections.unmodifiableSet(
            new HashSet<>(Arrays.asList(IWork13DocumentType.KEYNOTE13.getType(),
                    IWork13DocumentType.NUMBERS13.getType(),
                    IWork13DocumentType.PAGES13.getType(),
                    IWork13DocumentType.UNKNOWN13.getType())));

    @Override
    public Set<MediaType> getSupportedTypes(ParseContext context) {
        return supportedTypes;
    }

    @Override
    public void parse(TikaInputStream tis, ContentHandler handler, Metadata metadata,
                      ParseContext context) throws IOException, SAXException, TikaException {
        // Open the Zip stream
        // Use a File if we can, and an already open zip is even better
        ZipFile zipFile = null;
        ZipInputStream zipStream = null;
        Object container = tis.getOpenContainer();
        if (container instanceof ZipFile) {
            zipFile = (ZipFile) container;
        } else if (tis.hasFile()) {
            zipFile = ZipFile.builder().setFile(tis.getFile()).get();
        } else {
            zipStream = new ZipInputStream(tis);
        }
        XHTMLContentHandler xhtml = new XHTMLContentHandler(handler, metadata, context);
        xhtml.startDocument();

        MediaType type = null;
        if (zipFile != null) {
            type = processZipFile(zipFile, metadata, xhtml, context);
        } else if (zipStream != null) {
            type = processZipStream(zipStream, metadata, xhtml, context);
        }
        if (type != null) {
            if (type == IWork13DocumentType.UNKNOWN13.getType()) {
                type = guessTypeByExtension(metadata);
            }
            metadata.set(Metadata.CONTENT_TYPE, type.toString());
        }
        xhtml.endDocument();

    }

    private MediaType processZipStream(ZipInputStream zipStream, Metadata metadata,
                                       XHTMLContentHandler xhtml, ParseContext parseContext)
            throws TikaException, IOException, SAXException {
        MediaType type = null;
        byte[] mainEntryBytesForDetection = null;
        ZipEntry entry = zipStream.getNextEntry();
        EmbeddedDocumentExtractor embeddedDocumentExtractor =
                EmbeddedDocumentUtil.getEmbeddedDocumentExtractor(parseContext);
        while (entry != null) {
            byte[] mainEntryBytes = null;
            if (type == null) {
                if (IWORK13_MAIN_ENTRY.equals(entry.getName())) {
                    // Buffer the main entry's bytes so we can both attempt to decode the
                    // Snappy/protobuf-encoded document type and still make the content
                    // available to processZipEntry below (which ignores .iwa content anyway).
                    // The type is only used as a fallback after the full entry list has been
                    // scanned for a uniquely-identifying filename (e.g. a Keynote's
                    // Index/MasterSlide.iwa), since that must take priority regardless of
                    // where Index/Document.iwa happens to sort within the archive.
                    mainEntryBytes = IOUtils.toByteArray(
                            new BoundedInputStream(MAX_MAIN_ENTRY_DECODE_SIZE, zipStream));
                    mainEntryBytesForDetection = mainEntryBytes;
                } else {
                    type = IWork13DocumentType.detectIfPossible(entry);
                }
            }

            try (TemporaryResources tmp = new TemporaryResources()) {
                InputStream entryContent = mainEntryBytes != null ?
                        new ByteArrayInputStream(mainEntryBytes) : zipStream;
                TikaInputStream tis = TikaInputStream.get(entryContent, tmp, new Metadata());
                processZipEntry(entry, tis, metadata, xhtml, parseContext, embeddedDocumentExtractor);
            }
            entry = zipStream.getNextEntry();
        }
        if (type == null && mainEntryBytesForDetection != null) {
            type = IWork13DocumentType
                    .detectFromMainEntryBytes(new ByteArrayInputStream(mainEntryBytesForDetection));
        }
        if (type == null) {
            type = IWork13DocumentType.UNKNOWN13.getType();
        }
        return type;
    }

    private MediaType processZipFile(ZipFile zipFile, Metadata metadata,
                                     XHTMLContentHandler xhtml, ParseContext parseContext) throws TikaException {
        MediaType type = null;
        ZipArchiveEntry mainEntry = null;
        EmbeddedDocumentExtractor embeddedDocumentExtractor =
                EmbeddedDocumentUtil.getEmbeddedDocumentExtractor(parseContext);

        Enumeration<? extends ZipArchiveEntry> entries = zipFile.getEntries();
        Exception ex = null;
        while (entries.hasMoreElements()) {
            ZipArchiveEntry entry = entries.nextElement();

            if (type == null) {
                type = IWork13DocumentType.detectIfPossible(entry);
                if (IWORK13_MAIN_ENTRY.equals(entry.getName())) {
                    mainEntry = entry;
                }
            }
            try (TikaInputStream tis = TikaInputStream.get(zipFile.getInputStream(entry))) {
                processZipEntry(entry, tis, metadata, xhtml, parseContext, embeddedDocumentExtractor);
            } catch (SecurityException e) {
                throw e;
            } catch (Exception e) {
                ex = e;
            }
        }
        if (type == null && mainEntry != null) {
            try (InputStream is = new BoundedInputStream(MAX_MAIN_ENTRY_DECODE_SIZE,
                    zipFile.getInputStream(mainEntry))) {
                type = IWork13DocumentType.detectFromMainEntryBytes(is);
            } catch (IOException e) {
                // ignore, fall back to extension-based detection later
            }
        }
        if (type == null) {
            type = IWork13DocumentType.UNKNOWN13.getType();
        }
        if (ex != null) {
            throw new TikaException("problem processing zip file", ex);
        }
        return type;
    }

    private void processZipEntry(ZipEntry entry,
                                 TikaInputStream tis,
                                 Metadata metadata, XHTMLContentHandler xhtml,
                                 ParseContext parseContext,
                                 EmbeddedDocumentExtractor embeddedDocumentExtractor)
            throws TikaException, IOException, SAXException {
        String streamName = entry.getName();
        if (streamName == null) {
            return;
        }
        if ("Metadata/Properties.plist".equals(streamName)) {
            extractProperties(tis, metadata);
        } else if ("Metadata/BuildVersionHistory.plist".equals(streamName)) {
            extractVersionHistory(tis, metadata);
        } else if ("Metadata/DocumentIdentifier".equals(streamName)) {
            extractDocumentIdentifier(tis, metadata);
        } else if ("preview.jpg".equals(streamName)) {
            //process thumbnail
            Metadata embeddedMetadata = Metadata.newInstance(parseContext);
            embeddedMetadata.set(TikaCoreProperties.EMBEDDED_RESOURCE_TYPE,
                    TikaCoreProperties.EmbeddedResourceType.THUMBNAIL.toString());
            embeddedMetadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, streamName);
            handleEmbedded(tis, embeddedMetadata, xhtml, embeddedDocumentExtractor);
        } else if (streamName.equals("preview-micro.jpg") ||
                streamName.equals("preview-web.jpg")
                || streamName.endsWith(".iwa")) {
            //do nothing
        } else {
            Metadata embeddedMetadata = Metadata.newInstance(parseContext);
            embeddedMetadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, streamName);
            handleEmbedded(tis, embeddedMetadata, xhtml, embeddedDocumentExtractor);
        }
    }



    private void handleEmbedded(TikaInputStream tis, Metadata embeddedMetadata,
                                XHTMLContentHandler xhtml,
                                EmbeddedDocumentExtractor embeddedDocumentExtractor)
            throws IOException, SAXException, TikaException {
        if (embeddedDocumentExtractor.shouldParseEmbedded(embeddedMetadata)) {
            embeddedDocumentExtractor.parseEmbedded(tis, xhtml, embeddedMetadata, new ParseContext(), true);
        }
    }

    private void extractVersionHistory(InputStream inputStream, Metadata metadata) throws TikaException {
        try {
            NSObject rootObj = PropertyListParser.parse(inputStream);
            if (rootObj instanceof NSArray) {
                for (NSObject obj : ((NSArray)rootObj).getArray()) {
                    metadata.add(IWORKS_BUILD_VERSION_HISTORY, obj.toString());
                }
            }
        } catch (SecurityException e) {
            throw e;
        } catch (Exception e) {
            throw new TikaException("problem with plist", e);
        }

    }

    private void extractProperties(InputStream inputStream, Metadata metadata) throws TikaException {
        try {
            NSObject rootObj = PropertyListParser.parse(inputStream);
            if (rootObj instanceof NSDictionary) {
                NSDictionary dict = (NSDictionary)rootObj;
                for (String k : dict.keySet()) {
                    String v = dict.get(k).toString();
                    metadata.set(IWORKS_PREFIX + k, v);
                }
            }
        } catch (SecurityException e) {
            throw e;
        } catch (Exception e) {
            throw new TikaException("problem with plist", e);
        }
    }

    private void extractDocumentIdentifier(InputStream inputStream, Metadata metadata)
            throws IOException {
        byte[] bytes = new byte[36];
        int read = IOUtils.read(inputStream, bytes);
        if (read == 36) {
            metadata.set(IWORKS_DOC_ID, new String(bytes, StandardCharsets.ISO_8859_1));
        }
    }

    private MediaType guessTypeByExtension(Metadata metadata) {

        String fName = metadata.get(TikaCoreProperties.RESOURCE_NAME_KEY);
        if (fName == null) {
            return IWork13DocumentType.UNKNOWN13.getType();
        } else if (fName.toLowerCase(Locale.US).endsWith(".numbers")) {
            return IWork13DocumentType.NUMBERS13.getType();
        } else if (fName.toLowerCase(Locale.US).endsWith(".pages")) {
            return IWork13DocumentType.PAGES13.getType();
        } else if (fName.toLowerCase(Locale.US).endsWith(".key")) {
            return IWork13DocumentType.KEYNOTE13.getType();
        }
        return IWork13DocumentType.UNKNOWN13.getType();
    }

    /**
     * Maximum number of bytes we're willing to read from the main
     * {@code Index/Document.iwa} entry when trying to determine the
     * specific iWork 13 document type. The type information lives in the
     * very first Snappy-compressed block, so this is a generous bound
     * intended purely as a safety limit against malformed/adversarial files.
     */
    private static final int MAX_MAIN_ENTRY_DECODE_SIZE = 20 * 1024 * 1024;

    public enum IWork13DocumentType {
        KEYNOTE13(MediaType.application("vnd.apple.keynote.13")),
        NUMBERS13(MediaType.application("vnd.apple.numbers.13")),
        PAGES13(MediaType.application("vnd.apple.pages.13")),
        UNKNOWN13(MediaType.application("vnd.apple.unknown.13"));

        private final MediaType mediaType;

        IWork13DocumentType(MediaType mediaType) {
            this.mediaType = mediaType;
        }

        public static MediaType detect(ZipFile zipFile) {
            // First pass: rely purely on filename-based signals (e.g.
            // Index/MasterSlide*.iwa / Index/Slide*.iwa uniquely identify
            // Keynote). This must take priority over the main entry's
            // content-based type below, since a Keynote's Index/Document.iwa
            // entry can appear before those filename-identifying entries in
            // ZIP entry order.
            ZipArchiveEntry mainEntry = null;
            Enumeration<? extends ZipArchiveEntry> entries = zipFile.getEntries();
            while (entries.hasMoreElements()) {
                ZipArchiveEntry entry = entries.nextElement();
                MediaType type = IWork13DocumentType.detectIfPossible(entry);
                if (type != null) {
                    return type;
                }
                if (IWORK13_MAIN_ENTRY.equals(entry.getName())) {
                    mainEntry = entry;
                }
            }

            // Second pass: no uniquely-identifying filename was found, so fall
            // back to decoding the main document entry's content to
            // distinguish Numbers from Pages.
            if (mainEntry != null) {
                try (InputStream is = new BoundedInputStream(MAX_MAIN_ENTRY_DECODE_SIZE,
                        zipFile.getInputStream(mainEntry))) {
                    MediaType type = detectFromMainEntryBytes(is);
                    if (type != null) {
                        return type;
                    }
                } catch (IOException e) {
                    // ignore -- fall back to unknown/extension-based detection
                }
            }

            // If we get here, we don't know what it is
            return UNKNOWN13.getType();
        }

        /**
         * @return Specific type if this identifies one, otherwise null
         */
        public static MediaType detectIfPossible(ZipEntry entry) {
            String name = entry.getName();
            if (!name.endsWith(".iwa")) {
                return null;
            }

            // Is it a uniquely identifying filename?
            if (name.equals("Index/MasterSlide.iwa") || name.startsWith("Index/MasterSlide-")) {
                return KEYNOTE13.getType();
            }
            if (name.equals("Index/Slide.iwa") || name.startsWith("Index/Slide-")) {
                return KEYNOTE13.getType();
            }

            // The main document's type can only be determined by decoding the
            // Snappy-compressed archive and inspecting the first message's type;
            // see detectFromMainEntryBytes(InputStream) for callers that have
            // access to the entry's content.
            return null;
        }

        /**
         * Attempts to determine the specific iWork 13 document type ({@code NUMBERS13}
         * or {@code PAGES13}) by decoding the main {@code Index/Document.iwa} entry.
         * <p>
         * Each {@code .iwa} file is a sequence of blocks. Each block starts with a
         * 4-byte header (a zero byte followed by a 3-byte little-endian length of the
         * compressed payload that follows), and the payload itself is a standard
         * (non-framed) Snappy-compressed chunk. The first decompressed block begins
         * with a varint-prefixed {@code TSP.ArchiveInfo} protobuf message, whose
         * repeated {@code MessageInfo} sub-messages (field 2) each carry a
         * {@code type} (field 1, varint) identifying the kind of archive that
         * follows. Empirically (verified against the {@code testNumbers2013.numbers}
         * and {@code testPages2013.pages} test fixtures), a message type of
         * {@code 1} (TN::DocumentArchive) indicates a Numbers spreadsheet, and a
         * message type of {@code 10000} (TP::DocumentArchive) indicates a Pages
         * document.
         *
         * @param is the raw content of the {@code Index/Document.iwa} entry
         * @return the specific media type if it could be determined, otherwise
         * {@code null}
         */
        public static MediaType detectFromMainEntryBytes(InputStream is) {
            try {
                byte[] entryBytes = IOUtils.toByteArray(is);
                if (entryBytes.length < 4) {
                    return null;
                }
                // Only the first block is needed -- it contains the leading
                // ArchiveInfo message that identifies the document type.
                int compressedLength = (entryBytes[1] & 0xff) | ((entryBytes[2] & 0xff) << 8) |
                        ((entryBytes[3] & 0xff) << 16);
                int blockStart = 4;
                if (compressedLength <= 0 || blockStart + compressedLength > entryBytes.length) {
                    return null;
                }
                byte[] compressedBlock = Arrays.copyOfRange(entryBytes, blockStart,
                        blockStart + compressedLength);
                byte[] uncompressed = Snappy.uncompress(compressedBlock);

                int[] pos = {0};
                long archiveInfoLength = readVarint(uncompressed, pos);
                int archiveInfoEnd = pos[0] + (int) archiveInfoLength;
                if (archiveInfoEnd > uncompressed.length) {
                    return null;
                }
                Long messageType = readFirstMessageInfoType(uncompressed, pos[0], archiveInfoEnd);
                if (messageType == null) {
                    return null;
                }
                if (messageType == 1L) {
                    return NUMBERS13.getType();
                } else if (messageType == 10000L) {
                    return PAGES13.getType();
                }
                return null;
            } catch (IOException | RuntimeException e) {
                // Malformed/unexpected data -- fall back to null so that other
                // detection strategies (e.g. file extension) can be used instead.
                return null;
            }
        }

        /**
         * Parses the fields of a {@code TSP.ArchiveInfo} protobuf message looking for
         * the first repeated {@code MessageInfo} (field 2), then returns that
         * sub-message's {@code type} field (field 1).
         */
        private static Long readFirstMessageInfoType(byte[] data, int start, int end) {
            int[] pos = {start};
            while (pos[0] < end) {
                long tagAndWireType = readVarint(data, pos);
                int fieldNumber = (int) (tagAndWireType >>> 3);
                int wireType = (int) (tagAndWireType & 0x7);
                if (wireType == 0) {
                    // varint field, e.g. ArchiveInfo.identifier -- skip its value
                    readVarint(data, pos);
                } else if (wireType == 2) {
                    long length = readVarint(data, pos);
                    int subStart = pos[0];
                    int subEnd = subStart + (int) length;
                    if (subEnd > end) {
                        return null;
                    }
                    if (fieldNumber == 2) {
                        Long type = readMessageInfoType(data, subStart, subEnd);
                        if (type != null) {
                            return type;
                        }
                    }
                    pos[0] = subEnd;
                } else {
                    // Unsupported wire type for this minimal parse -- give up.
                    return null;
                }
            }
            return null;
        }

        private static Long readMessageInfoType(byte[] data, int start, int end) {
            int[] pos = {start};
            while (pos[0] < end) {
                long tagAndWireType = readVarint(data, pos);
                int fieldNumber = (int) (tagAndWireType >>> 3);
                int wireType = (int) (tagAndWireType & 0x7);
                if (wireType == 0) {
                    long value = readVarint(data, pos);
                    if (fieldNumber == 1) {
                        return value;
                    }
                } else if (wireType == 2) {
                    long length = readVarint(data, pos);
                    pos[0] += (int) length;
                } else {
                    return null;
                }
            }
            return null;
        }

        private static long readVarint(byte[] data, int[] pos) {
            long result = 0;
            int shift = 0;
            while (true) {
                byte b = data[pos[0]++];
                result |= ((long) (b & 0x7f)) << shift;
                if ((b & 0x80) == 0) {
                    break;
                }
                shift += 7;
            }
            return result;
        }

        public MediaType getType() {
            return mediaType;
        }
    }
}
