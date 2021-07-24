package org.apache.tika.parser.microsoft.onenote;

/**
 * 2.2.1.5 Stream Object Header
 * The Stream Object Header is either 8-bit, 16-bit or 32-bit indicating whether it is a single or
 * compound stream object, a start or end type for compound stream objects, and the length of data
 * after the header (if any). The length value does not include the size of the Stream Object Headers.
 */
public enum StreamObjectHeaderType {
    /**
     * 2.2.1.5.1 16-bit Stream Object Header Start
     */
    SOH_START_16(0x0),
    /**
     * 2.2.1.5.2 32-bit Stream Object Header Start
     */
    SOH_START_32(0x2),
    /**
     * 2.2.1.5.4 16-bit Stream Object Header End
     */
    SOH_END_16(0x3),
    /**
     * 2.2.1.5.3 8-bit Stream Object Header End
     */
    SOH_END_8(0x1);

    final int typeValue;
    StreamObjectHeaderType(int typeValue) {
        this.typeValue = typeValue;
    }
    public static StreamObjectHeaderType of(int type) {
        for (StreamObjectHeaderType t : StreamObjectHeaderType.values()) {
            if (t.typeValue == type) {
                return t;
            }
        }
        return null;
    }
}
