#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <array>
#include <cstring>
#include <trantor/net/inner/BufferNode.h>
namespace trantor
{
class MemBufferNode : public BufferNode
{
  public:
    MemBufferNode() = default;

    void getData(const char *&data, size_t &len) override
    {
        data = buffer_.peek();
        len = buffer_.readableBytes();
    }
    void retrieve(size_t len) override
    {
        buffer_.retrieve(len);
    }
    long long remainingBytes() const override
    {
        if (isDone_)
            return 0;
        return static_cast<long long>(buffer_.readableBytes());
    }
    bool isContiguousMemory() const override { return true; }
    bool canAppend() const override { return true; }
    void append(const char *data, size_t len) override
    {
        buffer_.append(data, len);
    }

  private:
    trantor::MsgBuffer buffer_;
};
// A partially sent buffer retains its original storage until its last byte
// has been written. Unlike MemBufferNode it cannot accept appended data.
class OwnedBufferNode : public BufferNode
{
  public:
    explicit OwnedBufferNode(MsgBuffer &&buffer) : buffer_(std::move(buffer)) {}
    bool isContiguousMemory() const override { return true; }
    void getData(const char *&data, size_t &len) override
    {
        data = buffer_.peek();
        len = buffer_.readableBytes();
    }
    void retrieve(size_t len) override { buffer_.retrieve(len); }
    long long remainingBytes() const override
    {
        return static_cast<long long>(buffer_.readableBytes());
    }

  private:
    MsgBuffer buffer_;
};

BufferNodePtr BufferNode::newOwnedBufferNode(MsgBuffer &&buffer)
{
    return make_segmented_shared<OwnedBufferNode>(std::move(buffer));
}
RawBufferNode BufferNode::newOwnedBufferNodeRaw(MsgBuffer &&buffer)
{
    return makeRawBufferNode<OwnedBufferNode>(std::move(buffer));
}

RawBufferNode BufferNode::newHeaderBodyNodeRaw(std::string_view header,
                                                  std::shared_ptr<const void> owner,
                                                  std::string_view body)
{
    return makeRawBufferNode<InlineHeaderBodyNode>(header, std::move(owner), body);
}

class SharedBufferNode : public BufferNode
{
  public:
    SharedBufferNode(std::shared_ptr<MsgBuffer> header,
                     std::shared_ptr<const void> bodyOwner,
                     std::string_view body)
        : header_(std::move(header)), bodyOwner_(std::move(bodyOwner)), body_(body)
    {
    }

    void getData(const char *&data, size_t &len) override
    {
        const auto bytes = header_->readableBytes() != 0
                               ? std::string_view(header_->peek(), header_->readableBytes())
                               : body_;
        data = bytes.data();
        len = bytes.size();
    }

    std::string_view nextData() const override
    {
        return header_->readableBytes() != 0 ? body_ : std::string_view{};
    }

    void retrieve(size_t len) override
    {
        const auto headerBytes = std::min(len, header_->readableBytes());
        header_->retrieve(headerBytes);
        body_.remove_prefix(len - headerBytes);
    }

    long long remainingBytes() const override
    {
        return static_cast<long long>(header_->readableBytes() + body_.size());
    }

  private:
    std::shared_ptr<MsgBuffer> header_;
    std::shared_ptr<const void> bodyOwner_;
    std::string_view body_;
};

BufferNodePtr BufferNode::newSharedBufferNode(std::shared_ptr<MsgBuffer> header,
                                             std::shared_ptr<const void> bodyOwner,
                                             std::string_view body)
{
    return make_segmented_shared<SharedBufferNode>(
        std::move(header), std::move(bodyOwner), body);
}
RawBufferNode BufferNode::newSharedBufferNodeRaw(std::shared_ptr<MsgBuffer> header,
                                                 std::shared_ptr<const void> bodyOwner,
                                                 std::string_view body)
{
    return makeRawBufferNode<SharedBufferNode>(
        std::move(header), std::move(bodyOwner), body);
}

class InlineBufferNode : public BufferNode
{
  public:
    InlineBufferNode(std::shared_ptr<MsgBuffer> header, std::string_view body)
        : header_(std::move(header)), bodySize_(body.size())
    {
        if (bodySize_ > kInlineBodyCapacity) bodySize_ = kInlineBodyCapacity;
        if (bodySize_ != 0) std::memcpy(body_.data(), body.data(), bodySize_);
    }

    void getData(const char *&data, size_t &len) override
    {
        if (header_->readableBytes() != 0) {
            data = header_->peek();
            len = header_->readableBytes();
        } else {
            data = body_.data() + bodyOffset_;
            len = bodySize_ - bodyOffset_;
        }
    }

    std::string_view nextData() const override
    {
        return header_->readableBytes() != 0
                   ? std::string_view(body_.data() + bodyOffset_, bodySize_ - bodyOffset_)
                   : std::string_view{};
    }

    void retrieve(size_t len) override
    {
        const auto headerBytes = std::min(len, header_->readableBytes());
        header_->retrieve(headerBytes);
        const auto bodyBytes = len - headerBytes;
        bodyOffset_ += std::min(bodyBytes, bodySize_ - bodyOffset_);
    }

    long long remainingBytes() const override
    {
        return static_cast<long long>(header_->readableBytes() + (bodySize_ - bodyOffset_));
    }

  private:
    std::shared_ptr<MsgBuffer> header_;
    std::array<char, kInlineBodyCapacity> body_{};
    size_t bodySize_ = 0;
    size_t bodyOffset_ = 0;
};

BufferNodePtr BufferNode::newInlineBufferNode(std::shared_ptr<MsgBuffer> header,
                                              std::string_view body)
{
    if (body.size() > kInlineBodyCapacity) return {};
    return make_segmented_shared<InlineBufferNode>(
        std::move(header), body);
}
RawBufferNode BufferNode::newInlineBufferNodeRaw(std::shared_ptr<MsgBuffer> header,
                                                 std::string_view body)
{
    if (body.size() > kInlineBodyCapacity) return {};
    return makeRawBufferNode<InlineBufferNode>(std::move(header), body);
}

BufferNodePtr BufferNode::newMemBufferNode()
{
    return make_segmented_shared<MemBufferNode>();
}
RawBufferNode BufferNode::newMemBufferNodeRaw()
{
    return makeRawBufferNode<MemBufferNode>();
}
}  // namespace trantor
