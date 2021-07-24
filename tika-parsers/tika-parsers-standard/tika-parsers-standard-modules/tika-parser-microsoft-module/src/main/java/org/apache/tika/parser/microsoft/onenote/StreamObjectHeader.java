package org.apache.tika.parser.microsoft.onenote;

/**
 * The Stream Object Header is either 8-bit, 16-bit or 32-bit indicating whether it is a single or
 * compound stream object, a start or end type for compound stream objects, and the length of data
 * after the header (if any). The length value does not include the size of the Stream Object Headers.
 */
public class StreamObjectHeader {
    /**
     * The full 32-bit unsigned integer header.
     */
    int fullHeader;

    /**
     * The type of stream object header this is.
     */
    int headerType;

    /**
     * If set, a bit that specifies a compound parse type is needed, and MUST end
     * with either an 8-bit Stream Object Header end (section 2.2.1.5.3) or a 16-bit Stream Object
     * Header end (section 2.2.1.5.4). If the bit is not set, it specifies a single object.
     */
    boolean compound;

    /**
     * The stream object type.
     */
    int type;

    /**
     * A 7-bit unsigned integer that specifies the length in bytes for additional data (if any)
     * before the next Stream Object Header start or Stream Object Header end.
     */
    long length;

    @Override
    public String toString() {
        return "StreamObjectHeader{" +
                "fullHeaderHex=0x" + Integer.toHexString(fullHeader) +
                ", fullHeaderBinary=" + Integer.toBinaryString(fullHeader) +
                ", headerType=0x" + Integer.toHexString(headerType) +
                ", compound=" + compound +
                ", type=0x" + Integer.toHexString(type) +
                ", typeName=" + StreamObjectType.of(type) +
                ", length=" + length +
                '}';
    }
}
