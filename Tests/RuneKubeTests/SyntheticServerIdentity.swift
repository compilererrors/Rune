import Foundation
import Security
import XCTest

/// Import the generated PEM pair in memory. Passing nil as the destination
/// keeps both items out of the user's keychain on every supported macOS.
func syntheticServerIdentity(certificate: URL, privateKey: URL) throws -> SecIdentity {
    func read(_ url: URL, type: CFTypeID) throws -> AnyObject {
        var format = SecExternalFormat.formatUnknown
        var itemType = SecExternalItemType.itemTypeUnknown
        var items: CFArray?
        let status = SecItemImport(
            try Data(contentsOf: url) as CFData, nil, &format, &itemType, [], nil, nil, &items
        )
        guard status == errSecSuccess, let item = (items as? [AnyObject])?.first,
              CFGetTypeID(item) == type else {
            throw NSError(domain: NSOSStatusErrorDomain, code: Int(status))
        }
        return item
    }
    let cert = try read(certificate, type: SecCertificateGetTypeID()) as! SecCertificate
    let key = try read(privateKey, type: SecKeyGetTypeID()) as! SecKey
    return try XCTUnwrap(SecIdentityCreate(nil, cert, key))
}
