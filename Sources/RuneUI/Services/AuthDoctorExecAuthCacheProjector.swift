import Foundation
import RuneCore
import RuneKube

public enum AuthDoctorExecAuthCacheProjector {
    public static func check(for diagnostic: KubernetesExecCredentialCacheDiagnostic) -> RuneHealthCheck {
        switch diagnostic.state {
        case .hit:
            return RuneHealthCheck(
                id: "exec-auth-cache",
                title: RuneLanguage.current.text(.authDoctorExecAuthCacheTitle),
                status: .passed,
                message: hitMessage(expiresAt: diagnostic.expiresAt)
            )
        case .miss:
            return RuneHealthCheck(
                id: "exec-auth-cache",
                title: RuneLanguage.current.text(.authDoctorExecAuthCacheTitle),
                status: .passed,
                message: RuneLanguage.current.text(.authDoctorExecAuthCacheMiss)
            )
        case .expired:
            return RuneHealthCheck(
                id: "exec-auth-cache",
                title: RuneLanguage.current.text(.authDoctorExecAuthCacheTitle),
                status: .warning,
                message: expiredMessage(expiresAt: diagnostic.expiresAt)
            )
        }
    }

    private static func hitMessage(expiresAt: Date?) -> String {
        guard let expiresAt else {
            return RuneLanguage.current.text(.authDoctorExecAuthCacheHitNoExpiry)
        }
        return RuneLanguage.current.text(.authDoctorExecAuthCacheHitUntil, ["time": timestamp(expiresAt)])
    }

    private static func expiredMessage(expiresAt: Date?) -> String {
        guard let expiresAt else {
            return RuneLanguage.current.text(.authDoctorExecAuthCacheExpired)
        }
        return RuneLanguage.current.text(.authDoctorExecAuthCacheExpiredAt, ["time": timestamp(expiresAt)])
    }

    private static func timestamp(_ date: Date) -> String {
        let formatter = ISO8601DateFormatter()
        formatter.formatOptions = [.withInternetDateTime]
        return formatter.string(from: date)
    }
}
