
namespace OtelTap
{
    /// <summary>
    /// Thrown if OtelTap fails to initialize
    /// </summary>
    public class OtelTapInitializationException : Exception
    {
        /// <summary>
        /// Error code returned by oteltap_core
        /// </summary>
        public OtelTapStatus ErrorCode { get; set; }

        public OtelTapInitializationException(string message, OtelTapStatus errorCode) : base(message)
        {
            this.ErrorCode = errorCode;
        }
    }
}
