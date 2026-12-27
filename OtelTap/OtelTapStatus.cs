
namespace OtelTap
{
    /// <summary>
    /// Status codes returned by oteltap_core, mirroring oteltap_status.h
    /// </summary>
    public enum OtelTapStatus
    {
        /// <summary>
        /// Success
        /// </summary>
        Ok = 0,

        /// <summary>
        /// The receiver could not be started
        /// </summary>
        StartFailed = -1,

        /// <summary>
        /// No receiver exists for the supplied handle
        /// </summary>
        InvalidHandle = -2,

        /// <summary>
        /// A required output pointer was null or a supplied string was not valid UTF-8
        /// </summary>
        InvalidArgument = -3,

        /// <summary>
        /// The receiver could not be started because the port is already in use
        /// </summary>
        PortTaken = -4,
    }
}
